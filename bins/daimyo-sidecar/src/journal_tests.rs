//! Journal tests against the dev S3, plus the replay guard's verdicts (§8.7).
//!
//! `DAIMYO_TEST_S3_URL` (default `http://127.0.0.1:9000`) and the dev bucket
//! `daimyo-dev` must be reachable, as for `snapshot_tests`. Each test journals
//! under its own prefix, so they run in parallel.

use std::path::Path;

use daimyo_archive::journal::{MANIFEST_KEY, Manifest};
use daimyo_archive::{DEFAULT_PRESIGN_TTL, ObjectStores, SessionWorkspace, StorageConfig};
use daimyo_types::contract::{AgentEvent, InterruptedToolCall};
use daimyo_types::grants::{JournalSink, SecretString};
use serde_json::{Value, json};

use crate::journal::{self, BatchVerdict, IncomingEvent, Journal, ListedAnnotations, ListedTool};

/// The dev bucket the snapshot tests use.
const BUCKET: &str = "daimyo-dev";

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "daimyo-journal-{}-{}-{}",
            label,
            std::process::id(),
            ulid::Ulid::generate()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A sink against the dev S3 with a unique prefix.
fn sink(prefix: &str, start_sequence: u64, guard: Vec<InterruptedToolCall>) -> JournalSink {
    let storage = StorageConfig::from_env();
    JournalSink {
        endpoint: storage.endpoint.parse().expect("the endpoint is a URL"),
        region: storage.region,
        bucket: BUCKET.to_owned(),
        prefix: prefix.to_owned(),
        access_key_id: storage.access_key_id,
        secret_access_key: SecretString::new(storage.secret_access_key),
        interval_secs: 5,
        start_sequence,
        resume_guard: guard,
    }
}

/// A fresh journal prefix.
fn prefix() -> String {
    format!("tasks/test/journal/{}/journal/", ulid::Ulid::generate())
}

/// Opens a journal over `workspace` with its own staging dir.
async fn open(prefix: &str, start_sequence: u64, workspace: &Path) -> (Journal, TempDir) {
    let staging = TempDir::new("staging");
    let journal = Journal::open(
        sink(prefix, start_sequence, Vec::new()),
        workspace.to_path_buf(),
        staging.path().to_path_buf(),
    )
    .await
    .expect("the journal opens");
    (journal, staging)
}

/// One posted event.
fn posted(event: AgentEvent) -> IncomingEvent {
    IncomingEvent { turn: None, event }
}

fn text(body: &str) -> AgentEvent {
    AgentEvent::Text {
        text: body.to_owned(),
        msg: None,
        block: None,
    }
}

fn tool_call(id: &str) -> AgentEvent {
    AgentEvent::ToolCall {
        id: id.to_owned(),
        name: "shell".to_owned(),
        args: json!({"command": "echo hi"}),
        server: None,
    }
}

fn tool_result(id: &str) -> AgentEvent {
    AgentEvent::ToolResult {
        id: id.to_owned(),
        ok: true,
        summary: "hi".to_owned(),
    }
}

/// The manifest a fresh journal adopts from `prefix`.
async fn adopted(prefix: &str, workspace: &Path) -> Manifest {
    let (journal, _staging) = open(prefix, 1, workspace).await;
    journal.manifest().clone()
}

/// A presigned GET of one journal object.
async fn presign(key: &str) -> url::Url {
    SessionWorkspace::new(ObjectStores::new(&StorageConfig::from_env()))
        .presign_key(BUCKET, key, DEFAULT_PRESIGN_TTL, http::Method::GET)
        .await
        .expect("the object presigns")
}

#[tokio::test]
async fn live_deltas_reject_the_entire_batch_without_advancing_sequence() {
    let prefix = prefix();
    let workspace = TempDir::new("delta-ws");
    let (mut journal, _staging) = open(&prefix, 1, workspace.path()).await;
    let delta = AgentEvent::TextDelta {
        msg: "m1".to_owned(),
        block: 0,
        kind: daimyo_types::contract::DeltaKind::Text,
        offset: 0,
        text: "live".to_owned(),
    };
    let error = journal
        .append(vec![posted(text("must not persist")), posted(delta)])
        .await
        .expect_err("live deltas cannot enter the journal");
    assert!(matches!(error, crate::error::Error::SnapshotRequest(_)));
    journal.sync().await.unwrap();
    assert_eq!(journal.manifest().last_sequence, 0);
    assert!(journal.manifest().segments.is_empty());

    journal.append(vec![posted(text("durable"))]).await.unwrap();
    journal.sync().await.unwrap();
    let manifest = adopted(&prefix, workspace.path()).await;
    assert_eq!(manifest.last_sequence, 1);
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(manifest.segments[0].first_sequence, 1);
    assert_eq!(manifest.segments[0].last_sequence, 1);
}

#[tokio::test]
async fn a_tool_result_commits_the_events_and_the_workspace() {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    std::fs::write(workspace.path().join("notes.txt"), b"alpha").unwrap();
    std::fs::create_dir_all(workspace.path().join(".daimyo/harness")).unwrap();
    std::fs::write(
        workspace.path().join(".daimyo/harness/sessions.json"),
        b"{}",
    )
    .unwrap();

    let (mut journal, _staging) = open(&prefix, 1, workspace.path()).await;
    // A lone text event waits for the interval: nothing is committed yet.
    let last = journal
        .append(vec![posted(text("thinking"))])
        .await
        .unwrap();
    assert_eq!(last, 0);
    // The tool result flushes the events and archives the workspace.
    let last = journal
        .append(vec![posted(tool_call("t1")), posted(tool_result("t1"))])
        .await
        .unwrap();
    assert_eq!(last, 3);

    let manifest = adopted(&prefix, workspace.path()).await;
    assert_eq!(manifest.last_sequence, 3);
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(manifest.segments[0].first_sequence, 1);
    assert_eq!(manifest.segments[0].last_sequence, 3);
    let chain = manifest.restore_chain().expect("a chain");
    assert!(chain.increments.is_empty(), "the first archive is a base");

    // The segment holds the three events with their sequences.
    let segment = presign(&manifest.segments[0].key).await;
    let body = reqwest::get(segment).await.unwrap().bytes().await.unwrap();
    let lines: Vec<daimyo_archive::journal::JournalLine> = String::from_utf8(body.to_vec())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0].sequence, 1);
    assert_eq!(lines[2].sequence, 3);
    assert_eq!(lines[2].event["type"], "tool_result");
}

#[tokio::test]
async fn a_restore_replays_the_chain_with_changes_and_deletions() {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    std::fs::write(workspace.path().join("keep.txt"), b"v1").unwrap();
    std::fs::write(workspace.path().join("gone.txt"), b"bye").unwrap();

    let (mut journal, _staging) = open(&prefix, 1, workspace.path()).await;
    journal
        .append(vec![posted(tool_result("t1"))])
        .await
        .unwrap();
    // A later turn: one file changes, one is deleted.
    std::fs::write(workspace.path().join("keep.txt"), b"v2-longer").unwrap();
    std::fs::remove_file(workspace.path().join("gone.txt")).unwrap();
    journal
        .append(vec![posted(tool_result("t2"))])
        .await
        .unwrap();

    let manifest = adopted(&prefix, workspace.path()).await;
    let chain = manifest.restore_chain().expect("a chain");
    assert_eq!(chain.increments.len(), 1, "the second sync is an increment");
    assert_eq!(chain.increments[0].deleted, vec!["gone.txt".to_owned()]);

    let restored = TempDir::new("restored");
    let mut objects = vec![presign(&chain.base.key).await];
    for increment in &chain.increments {
        objects.push(presign(&increment.key).await);
    }
    let summary = journal::restore_journal(
        &presign(&format!("{prefix}{MANIFEST_KEY}")).await,
        &objects,
        restored.path(),
        TempDir::new("spool").path(),
    )
    .await
    .expect("the chain restores");
    assert_eq!(summary.objects, 2);
    assert_eq!(
        std::fs::read(restored.path().join("keep.txt")).unwrap(),
        b"v2-longer",
        "the increment's content wins"
    );
    assert!(
        !restored.path().join("gone.txt").exists(),
        "the recorded deletion is applied"
    );
}

/// A fork at turn 1 must not carry a file that turn 2's CLI wrote, even when a
/// timer sync lands before turn 2's first event is posted (§8.7).
#[tokio::test]
async fn a_turn_tags_the_state_it_wrote_and_no_later_state() {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    std::fs::write(workspace.path().join("notes.txt"), b"alpha").unwrap();
    let (mut journal, _staging) = open(&prefix, 1, workspace.path()).await;
    journal.begin_turn(1).await.unwrap();
    std::fs::write(workspace.path().join("turn1.txt"), b"one").unwrap();
    journal
        .append(vec![posted(tool_result("t1"))])
        .await
        .unwrap();
    // Turn 2 starts: its CLI writes a file before any of its events arrive.
    journal.begin_turn(2).await.unwrap();
    std::fs::write(workspace.path().join("turn2.txt"), b"two").unwrap();
    journal.sync().await.unwrap();

    let manifest = adopted(&prefix, workspace.path()).await;
    let chain = manifest.restore_chain().expect("a chain");
    let tags: Vec<Option<u32>> = chain.increments.iter().map(|inc| inc.turn).collect();
    assert_eq!(
        tags,
        vec![Some(1), Some(2)],
        "turn 2's file is archived under turn 2"
    );
    let fork = manifest.forked(1);
    let fork_chain = fork.restore_chain().expect("a chain");
    let kept: Vec<Option<u32>> = fork_chain.increments.iter().map(|inc| inc.turn).collect();
    assert_eq!(
        kept,
        vec![Some(1)],
        "a fork at turn 1 keeps no turn-2 state"
    );
}

#[tokio::test]
async fn a_resumed_journal_continues_the_sequence_and_the_chain() {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    std::fs::write(workspace.path().join("a.txt"), b"one").unwrap();

    let (mut first, _staging) = open(&prefix, 1, workspace.path()).await;
    first
        .append(vec![
            posted(text("before the crash")),
            posted(tool_result("t1")),
        ])
        .await
        .unwrap();
    let committed = first.manifest().last_sequence;
    assert_eq!(committed, 2);

    // The engine relaunches the pod: a new journal adopts the manifest and
    // continues the numbering where the crash left off.
    let (mut second, _staging) = open(&prefix, committed + 1, workspace.path()).await;
    assert_eq!(
        second.manifest().segments.len(),
        1,
        "the segment is adopted"
    );
    second
        .append(vec![posted(tool_result("t2"))])
        .await
        .unwrap();

    let manifest = adopted(&prefix, workspace.path()).await;
    assert_eq!(manifest.last_sequence, 3);
    assert_eq!(manifest.segments.len(), 2);
    assert_eq!(manifest.segments[1].first_sequence, 3, "no gap, no repeat");
    assert_eq!(
        manifest.chains.len(),
        2,
        "the resumed pod starts a fresh base generation"
    );
}

#[tokio::test]
async fn the_guard_answers_an_unsafe_retry_as_interrupted_once() {
    let mut call = echo_call("t1");
    call.output = Some(json!("partial"));
    let (mut journal, _workspace, _staging) = armed(vec![call]).await;
    // Before the server's tools are known, the call is not known to be safe.
    journal
        .annotations()
        .learn("tools", &[listed("shell", Some(false), None)]);
    let answers = match journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]) {
        BatchVerdict::Interrupt(answers) => answers,
        other => panic!("an unsafe retry is interrupted, got {other:?}"),
    };
    assert_eq!(answers.len(), 1);
    assert_eq!(
        answers[0].0, 0,
        "the answer names the retried call's position"
    );
    let result = &answers[0].1;
    assert_eq!(result["isError"], true);
    assert_eq!(result["structuredContent"]["status"], "tool_interrupted");
    assert_eq!(result["structuredContent"]["id"], "t1");
    assert_eq!(result["structuredContent"]["output"], "partial");
    // The guard stands down: the agent's own next call passes through.
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Pass
    );
}

#[tokio::test]
async fn every_call_open_at_the_loss_is_guarded_once_each() {
    // Two calls were in flight when the instance was lost: each retry is
    // answered, and neither runs.
    let deploy = open_call("t2", "deploy", json!({"target": "prod"}), Some("tools"));
    let (mut journal, _workspace, _staging) = armed(vec![echo_call("t1"), deploy]).await;
    for (name, args, id) in [
        ("shell", echo_args(), "t1"),
        ("deploy", json!({"target": "prod"}), "t2"),
    ] {
        match journal.claim_batch("tools", &[request_call(0, name, args)]) {
            BatchVerdict::Interrupt(answers) => {
                assert_eq!(answers[0].1["structuredContent"]["id"], id);
            }
            other => panic!("the {name} retry is interrupted, got {other:?}"),
        }
    }
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Pass,
        "the agent's own call is its decision"
    );
    assert_eq!(
        journal.claim_batch(
            "tools",
            &[request_call(0, "deploy", json!({"target": "prod"}))]
        ),
        BatchVerdict::Pass
    );
}

#[tokio::test]
async fn a_batch_with_an_unsafe_open_call_keeps_its_safe_one_armed() {
    let read = open_call("t1", "read", json!({"path": "a"}), Some("tools"));
    let (mut journal, _workspace, _staging) = armed(vec![read, echo_call("t2")]).await;
    journal.annotations().learn(
        "tools",
        &[
            listed("read", Some(true), None),
            listed("shell", None, None),
        ],
    );
    let batch = [
        request_call(0, "read", json!({"path": "a"})),
        request_call(1, "shell", echo_args()),
    ];
    match journal.claim_batch("tools", &batch) {
        BatchVerdict::Interrupt(answers) => {
            // Only the unsafe call is answered, by its position; nothing runs.
            assert_eq!(answers.len(), 1);
            assert_eq!(answers[0].0, 1);
            assert_eq!(answers[0].1["structuredContent"]["id"], "t2");
        }
        other => panic!("the batch is interrupted, got {other:?}"),
    }
    // The safe call stayed armed: the agent's resend of it is forwarded.
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "read", json!({"path": "a"}))]),
        BatchVerdict::Forward
    );
}

#[tokio::test]
async fn an_interrupted_answer_is_journaled_as_the_calls_result() {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    let staging = TempDir::new("staging");
    let mut journal = Journal::open(
        sink(&prefix, 1, vec![echo_call("t1")]),
        workspace.path().to_path_buf(),
        staging.path().to_path_buf(),
    )
    .await
    .unwrap();
    assert!(matches!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Interrupt(_)
    ));
    // The agent's next tool result flushes the answer with it.
    journal
        .append(vec![posted(tool_call("t2")), posted(tool_result("t2"))])
        .await
        .unwrap();

    // The answer is the first event of the segment, so a later resume does
    // not find t1 open.
    let manifest = adopted(&prefix, workspace.path()).await;
    let segment = presign(&manifest.segments[0].key).await;
    let body = reqwest::get(segment).await.unwrap().bytes().await.unwrap();
    let lines: Vec<daimyo_archive::journal::JournalLine> = String::from_utf8(body.to_vec())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0].sequence, 1);
    assert_eq!(lines[0].event["type"], "tool_result");
    assert_eq!(lines[0].event["id"], "t1");
    assert_eq!(lines[0].event["ok"], false);
    assert_eq!(lines[2].sequence, 3);
}

#[tokio::test]
async fn the_guard_forwards_a_read_only_retry() {
    let call = open_call("t1", "read", json!({"path": "a"}), Some("tools"));
    let (mut journal, _workspace, _staging) = armed(vec![call]).await;
    journal
        .annotations()
        .learn("tools", &[listed("read", Some(true), None)]);
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "read", json!({"path": "a"}))]),
        BatchVerdict::Forward
    );
}

#[tokio::test]
async fn a_different_call_is_the_agents_own() {
    let (mut journal, _workspace, _staging) = armed(vec![echo_call("t1")]).await;
    assert_eq!(
        journal.claim_batch(
            "tools",
            &[request_call(0, "shell", json!({"command": "echo there"}))]
        ),
        BatchVerdict::Pass
    );
    assert_eq!(
        journal.claim_batch("other", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Pass
    );
}

#[tokio::test]
async fn an_mcp_name_is_guarded_as_the_servers_tool() {
    // Claude Code journals mcp__<server>__<tool> and Codex or omp <server>/<tool>,
    // both without a server field: the guard matches the tool the proxy sees.
    for name in ["mcp__tools__shell", "tools/shell"] {
        let (mut journal, _workspace, _staging) =
            armed(vec![open_call("t1", name, echo_args(), None)]).await;
        assert!(
            matches!(
                journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
                BatchVerdict::Interrupt(_)
            ),
            "{name} is guarded as tools/shell"
        );
    }
    // The same tool name on another server is the agent's own call.
    let (mut journal, _workspace, _staging) = armed(vec![open_call(
        "t1",
        "mcp__other__shell",
        echo_args(),
        None,
    )])
    .await;
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Pass
    );
}

#[tokio::test]
async fn an_idempotent_tool_is_forwarded_on_retry() {
    let (mut journal, _workspace, _staging) = armed(vec![echo_call("t1")]).await;
    journal
        .annotations()
        .learn("tools", &[listed("shell", None, Some(true))]);
    assert_eq!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Forward
    );
}

#[tokio::test]
async fn a_tool_without_hints_is_interrupted_on_retry() {
    let (mut journal, _workspace, _staging) = armed(vec![echo_call("t1")]).await;
    journal
        .annotations()
        .learn("tools", &[listed("shell", None, None)]);
    assert!(matches!(
        journal.claim_batch("tools", &[request_call(0, "shell", echo_args())]),
        BatchVerdict::Interrupt(_)
    ));
}

/// One interrupted call, as a harness journals it.
fn open_call(id: &str, name: &str, args: Value, server: Option<&str>) -> InterruptedToolCall {
    InterruptedToolCall {
        id: id.to_owned(),
        name: name.to_owned(),
        args,
        server: server.map(str::to_owned),
        output: None,
    }
}

/// The `shell` call of the guard tests: `echo hi` on the `tools` grant.
fn echo_call(id: &str) -> InterruptedToolCall {
    open_call(id, "shell", echo_args(), Some("tools"))
}

fn echo_args() -> Value {
    json!({"command": "echo hi"})
}

/// One `tools/call` of a request, at `position`.
fn request_call(position: usize, name: &str, args: Value) -> (usize, String, Value) {
    (position, name.to_owned(), args)
}

/// One `tools/list` entry with its hints.
fn listed(name: &str, read_only: Option<bool>, idempotent: Option<bool>) -> ListedTool {
    ListedTool {
        name: name.to_owned(),
        annotations: ListedAnnotations {
            read_only_hint: read_only,
            idempotent_hint: idempotent,
        },
    }
}

/// A journal armed with `calls`; its directories live as long as the returned guards.
async fn armed(calls: Vec<InterruptedToolCall>) -> (Journal, TempDir, TempDir) {
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    let staging = TempDir::new("staging");
    let journal = Journal::open(
        sink(&prefix, 1, calls),
        workspace.path().to_path_buf(),
        staging.path().to_path_buf(),
    )
    .await
    .unwrap();
    (journal, workspace, staging)
}

/// A stand-in S3 endpoint that refuses a PUT without a `Content-Length` with
/// 411 Length Required, as RustFS does in CI. It answers a GET with 404 (no
/// manifest yet) and every PUT that carries a length with 200.
async fn length_enforcing_endpoint() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the stub binds");
    let address = listener.local_addr().expect("the stub has an address");
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let head_end = loop {
                    let mut chunk = [0u8; 8192];
                    let read = socket.read(&mut chunk).await.unwrap_or(0);
                    if read == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..read]);
                    if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break end + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
                let method = head.split_whitespace().next().unwrap_or("").to_owned();
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .and_then(|value| value.trim().parse::<usize>().ok());
                let status = if method == "get" {
                    "404 Not Found"
                } else if let Some(length) = length {
                    let mut have = buf.len() - head_end;
                    while have < length {
                        let mut chunk = [0u8; 8192];
                        let read = socket.read(&mut chunk).await.unwrap_or(0);
                        if read == 0 {
                            break;
                        }
                        have += read;
                    }
                    "200 OK"
                } else {
                    "411 Length Required"
                };
                let response =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    format!("http://{address}")
}

#[tokio::test]
async fn a_streamed_archive_is_sent_with_its_length() {
    let endpoint = length_enforcing_endpoint().await;
    let prefix = prefix();
    let workspace = TempDir::new("ws");
    std::fs::write(workspace.path().join("notes.txt"), b"alpha").unwrap();
    let staging = TempDir::new("staging");
    let mut at_stub = sink(&prefix, 1, Vec::new());
    at_stub.endpoint = endpoint.parse().expect("the stub is a URL");
    let mut journal = Journal::open(
        at_stub,
        workspace.path().to_path_buf(),
        staging.path().to_path_buf(),
    )
    .await
    .expect("the journal opens");
    // The tool result flushes the events and streams the workspace archive:
    // the stub refuses the archive PUT unless it carries a Content-Length.
    journal
        .append(vec![posted(tool_call("t1")), posted(tool_result("t1"))])
        .await
        .expect("the flush lands on an endpoint that requires a length");
    assert_eq!(journal.manifest().last_sequence, 2);
    assert!(
        journal.manifest().restore_chain().is_some(),
        "the archive was stored as the chain's base"
    );
}

#[tokio::test]
async fn corrupt_state_archive_restore_reports_object_key_and_tar_error() {
    use sha2::{Digest, Sha256};

    let prefix = prefix();
    let object_key = format!("{prefix}state/base-1.tar.zst");
    let manifest_key = format!("{prefix}{MANIFEST_KEY}");
    let mut header = tar::Header::new_gnu();
    header.set_path("saved.txt").unwrap();
    header.set_mode(0o644);
    header.set_size(5);
    // A valid checksum cannot conceal an invalid octal numeric header field.
    header.as_mut_bytes()[124..136].fill(b'x');
    header.set_cksum();
    let mut raw = header.as_bytes().to_vec();
    raw.extend_from_slice(b"saved");
    raw.resize(2048, 0);
    let packed = zstd::stream::encode_all(raw.as_slice(), 1).unwrap();
    let digest = hex::encode(Sha256::digest(&packed));
    let manifest = json!({
        "version": 1,
        "lastSequence": 1,
        "segments": [],
        "chains": [{
            "generation": 1,
            "base": {"key": object_key, "bytes": packed.len(), "sha256": digest},
            "increments": []
        }],
        "updated": "2026-10-13T00:00:00Z"
    });
    let stores = ObjectStores::new(&StorageConfig::from_env());
    for (key, body) in [
        (object_key.clone(), packed),
        (manifest_key.clone(), serde_json::to_vec(&manifest).unwrap()),
    ] {
        daimyo_archive::journal::write_object(&stores, BUCKET, &key, bytes::Bytes::from(body))
            .await
            .unwrap();
    }
    let workspace = TempDir::new("corrupt-restore-workspace");
    let spool = TempDir::new("corrupt-restore-spool");
    let result = journal::restore_journal(
        &presign(&manifest_key).await,
        &[presign(&object_key).await],
        workspace.path(),
        spool.path(),
    )
    .await;
    let error = match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("a corrupt tar numeric field must fail real journal extraction"),
    };
    assert!(error.contains(&object_key), "{error}");
    assert!(error.contains("restore failed"), "{error}");
    assert!(
        error.contains("numeric") || error.contains("size") || error.contains("header"),
        "{error}"
    );
    assert!(!workspace.path().join("saved.txt").exists());
    assert_eq!(std::fs::read_dir(spool.path()).unwrap().count(), 0);
}
