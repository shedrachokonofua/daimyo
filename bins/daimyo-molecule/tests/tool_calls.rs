//! Open tool calls, seen through the real agent component on the pinned host
//! and the runner's own tracing layer.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_a2a::{KIND_MESSAGE, Message, Part, Role};
use daimyo_launcher::{LaunchSpec, LaunchTarget, Runtime};
use daimyo_molecule::run::Run;
use daimyo_types::contract::{SessionContext, TaskContext, TaskMessage};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use support::{Logs, Reply, Upstream, until};

const EVERY: Duration = Duration::from_millis(400);
const CALL: &str = "mcp__daimyo__call_tool";
const INNER: &str = "mcp__fake__hang";

fn hang(key: &str) -> Reply {
    Reply::Call(
        CALL,
        json!({"server": "fake", "tool": "hang", "arguments": {"key": key, "secret": "s3cr3t"}}),
    )
}

/// The prompts say what the agent does: `background <key>` starts a job whose
/// child runs `child <key>`, `foreground <key>` calls the hanging tool itself,
/// and `stop <job>` stops a job.
fn script(messages: &[Value]) -> Reply {
    let last_user = messages
        .iter()
        .rposition(|message| message["role"] == "user")
        .unwrap_or_default();
    let prompt = messages[last_user]["content"].to_string();
    let answered = messages[last_user..]
        .iter()
        .filter(|message| message["role"] == "tool")
        .count();
    let word = |after: &str| {
        let rest = prompt.split_once(after)?.1;
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
            .unwrap_or(rest.len());
        Some(rest[..end].to_owned())
    };
    if let Some(key) = word("child-of ") {
        // A short call first, then the one that stays open.
        return match answered {
            0 => Reply::Call(
                CALL,
                json!({"server": "fake", "tool": "echo", "arguments": {}}),
            ),
            1 => hang(&key),
            _ => Reply::Text("child done"),
        };
    }
    if answered > 0 {
        return Reply::Text("done");
    }
    if let Some(key) = word("background ") {
        Reply::Call(
            "task",
            json!({"description": key, "prompt": format!("child-of {key}"),
                "run_in_background": true}),
        )
    } else if let Some(key) = word("foreground ") {
        hang(&key)
    } else if let Some(job) = word("stop ") {
        Reply::Call("jobs", json!({"action": "stop", "job_id": job}))
    } else {
        Reply::Text("done")
    }
}

fn spec(session: &SessionId, image: &str, upstream: &str) -> LaunchSpec {
    let workload = Workload::Session(session.clone());
    let grants = GrantsFile::new(
        workload.clone(),
        vec![
            IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: format!("{upstream}/v1").parse().expect("url"),
                token: SecretString::new("key"),
                fallbacks: Default::default(),
                gateway: false,
                models: Vec::new(),
            },
            IssuedGrant::DaimyoApi {
                name: "daimyo".to_owned(),
                upstream: upstream.parse().expect("url"),
                token: SecretString::new("token"),
            },
            IssuedGrant::Mcp {
                name: "fake".to_owned(),
                upstream: format!("{upstream}/mcp").parse().expect("url"),
                credential: None,
                tools: None,
                files: None,
            },
        ],
    );
    LaunchSpec {
        runtime: Runtime::Molecule,
        target: LaunchTarget {
            org: OrgName::new("acme").expect("org"),
            project: ProjectName::new("web").expect("project"),
            agent: AgentName::new("worker").expect("agent"),
            workload,
        },
        image: image.to_owned(),
        resources: serde_json::from_value(json!({
            "cpu": "1", "memory": "1Gi", "workspace": "1Gi",
            "requests": {"cpu": "100m", "memory": "256Mi"}
        }))
        .expect("resources"),
        env: BTreeMap::from([("DAIMYO_JOB_GENERATION".to_owned(), "1".to_owned())]),
        grants,
        config_bundle: json!({"harness": {
            "kind": "molecule", "model": "moira/strong", "systemPrompt": "Do as asked.",
            "tools": {"bash": true, "files": true, "web": false},
            "backgroundJobs": {"enabled": true},
            "operations": [{"name": "chat", "structured": false}]
        }}),
        deadline: Utc::now() + chrono::TimeDelta::minutes(10),
        sidecar_image: "sidecar@sha256:0000".to_owned(),
        namespace: "org-acme-tasks".to_owned(),
        restore: None,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        mounts: Vec::new(),
        workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
        cache_affinity: None,
    }
}

/// A session being driven turn by turn.
struct Session {
    id: SessionId,
    run: Arc<Run>,
    turns: u32,
}

impl Session {
    /// Starts a turn. Returns the engine task and the A2A task.
    async fn turn(&mut self, prompt: String) -> (TaskId, String) {
        self.turns += 1;
        let task = TaskId::generate();
        let message = TaskMessage {
            operation: OperationName::new("chat").expect("operation"),
            input: json!({"prompt": prompt}),
            task: TaskContext {
                id: task.clone(),
                org: OrgName::new("acme").expect("org"),
                project: ProjectName::new("web").expect("project"),
                agent: AgentName::new("worker").expect("agent"),
                revision: RevisionId::from_number(1).expect("revision"),
                config_version: 1,
                deadline: Utc::now() + chrono::TimeDelta::minutes(5),
                trigger: TriggerInfo::new(TriggerKind::Api, "test"),
                session: Some(SessionContext {
                    id: self.id.clone(),
                    turn: self.turns,
                    resumed: false,
                    checkpoint: None,
                    history: None,
                    background_jobs: None,
                }),
                resume: None,
                model: None,
                reasoning_effort: None,
                attribution: Default::default(),
            },
        };
        let message = Message {
            kind: KIND_MESSAGE.to_owned(),
            role: Role::User,
            parts: vec![Part::data(serde_json::to_value(message).expect("json")).expect("part")],
            message_id: ulid::Ulid::generate().to_string(),
            task_id: None,
            context_id: None,
            metadata: None,
            extensions: Vec::new(),
            reference_task_ids: Vec::new(),
        };
        let (replay, _live) = self.run.start_turn(message).await.expect("turn");
        let a2a = match replay.first() {
            Some(daimyo_a2a::StreamResult::Task(task)) => task.id.clone(),
            Some(daimyo_a2a::StreamResult::StatusUpdate(update)) => update.task_id.clone(),
            other => panic!("unexpected first event: {other:?}"),
        };
        (task, a2a)
    }

    async fn idle(&self) {
        let waited = tokio::time::timeout(Duration::from_secs(60), async {
            while self.run.busy().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        waited.await.expect("the turn ends");
    }
}

fn of<'a>(lines: &'a [Value], task: &TaskId) -> Vec<&'a Value> {
    lines
        .iter()
        .filter(|line| line["task_id"] == task.to_string().as_str())
        .collect()
}

/// The lines of the hanging call of `task`.
fn open_reports(logs: &Logs, task: &TaskId) -> Vec<Value> {
    of(&logs.lines("tool call still running"), task)
        .into_iter()
        .filter(|line| line["gen_ai.tool.name"] == INNER)
        .cloned()
        .collect()
}

/// No report of `task`'s hanging call arrives over three intervals.
async fn assert_quiet(logs: &Logs, task: &TaskId, after: &str) {
    tokio::time::sleep(EVERY).await;
    let seen = open_reports(logs, task).len();
    tokio::time::sleep(EVERY * 3).await;
    if open_reports(logs, task).len() != seen {
        for line in logs.lines("tool call still running") {
            eprintln!("{line}");
        }
        for line in logs.lines("tool call started") {
            eprintln!("{line}");
        }
        panic!("the reports go on after {after}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_tool_calls_are_reported_until_they_end() {
    let Some((components, image)) = support::agent() else {
        eprintln!("skipped: molecule-agent is not built");
        return;
    };
    let logs = Logs::install(EVERY);
    let upstream = Upstream::start(script).await;
    let runner = support::runner(components, "runner-1", 0);
    let id = SessionId::generate();
    let run = runner
        .pool
        .create(spec(&id, image, &upstream.url))
        .await
        .expect("run");
    let mut session = Session { id, run, turns: 0 };
    let workload = session.id.to_string();

    // A job whose child hangs, past the end of the turn that started it.
    let (task, a2a) = session.turn("background one".to_owned()).await;
    assert_ne!(task.to_string(), a2a);
    until("the child's call", || upstream.hanging("one")).await;
    session.idle().await;
    until("two reports", || open_reports(logs, &task).len() >= 2).await;
    let started = logs.lines("tool call started");
    let started = of(&started, &task);
    let call = started
        .iter()
        .find(|line| line["gen_ai.tool.name"] == INNER)
        .expect("the hanging call started under its inner name");
    assert_eq!(call["a2a_task_id"], a2a.as_str());
    let path = call["molecule.agent.path"].as_str().expect("path");
    let job = path.strip_prefix("root/").expect("a job's path").to_owned();
    assert!(call.get("molecule.tool.elapsed_ms").is_none());
    let reports = open_reports(logs, &task);
    let elapsed: Vec<u64> = reports
        .iter()
        .map(|line| line["molecule.tool.elapsed_ms"].as_u64().expect("elapsed"))
        .collect();
    assert!(elapsed[0] >= 400 && elapsed[1] >= 800, "{elapsed:?}");
    assert_eq!(
        reports[0]["gen_ai.tool.call.id"],
        call["gen_ai.tool.call.id"]
    );
    // The short calls started and never reported.
    for short in ["mcp__fake__echo", "task"] {
        assert!(started.iter().any(|line| line["gen_ai.tool.name"] == short));
        assert!(
            !of(&logs.lines("tool call still running"), &task)
                .iter()
                .any(|line| line["gen_ai.tool.name"] == short)
        );
    }

    // Completion.
    upstream.release("one");
    assert_quiet(logs, &task, "completion").await;
    session.idle().await;

    // Job stop.
    let (task, _) = session.turn("background two".to_owned()).await;
    until("the child's call", || upstream.hanging("two")).await;
    session.idle().await;
    until("a report", || !open_reports(logs, &task).is_empty()).await;
    let second = open_reports(logs, &task)[0]["molecule.agent.path"]
        .as_str()
        .expect("path")
        .trim_start_matches("root/")
        .to_owned();
    assert_ne!(second, job);
    session.turn(format!("stop {second}")).await;
    session.idle().await;
    assert_quiet(logs, &task, "job stop").await;

    // Turn cancel.
    let (task, a2a) = session.turn("foreground three".to_owned()).await;
    until("the call", || upstream.hanging("three")).await;
    until("a report", || !open_reports(logs, &task).is_empty()).await;
    assert_eq!(open_reports(logs, &task)[0]["molecule.agent.path"], "root");
    session.run.cancel(&a2a).await.expect("cancel");
    assert_quiet(logs, &task, "turn cancel").await;
    session.idle().await;

    // Run removal, with a job still in its call.
    let (task, _) = session.turn("background four".to_owned()).await;
    until("the child's call", || upstream.hanging("four")).await;
    session.idle().await;
    until("a report", || !open_reports(logs, &task).is_empty()).await;
    runner.pool.remove(&workload).await;
    assert_quiet(logs, &task, "run removal").await;

    for message in ["tool call started", "tool call still running"] {
        assert!(
            !logs
                .lines(message)
                .iter()
                .any(|line| line.to_string().contains("s3cr3t"))
        );
    }
}
