//! The task archive and its artifacts, against the dev stack.
//!
//! `task dev:up`, then `cargo test -p daimyo-archive`.
//!
//! Every test writes under its own task id, so the tests can run in parallel
//! against the shared `daimyo-dev` bucket.

use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use futures::stream;
use object_store::ObjectStore;
use object_store::ObjectStoreExt as _;
use object_store::path::Path;
use serde_json::{Value, json};

use daimyo_archive::{
    ArchiveError, ArchivedGrant, ArchivedRevision, ArchivedTurn, ArtifactRef, Cost, ObjectStores,
    SessionRecord, StorageConfig, TaskArchive, TaskRecord, Timings, read_jsonl,
};
use daimyo_store::grants::GrantRow;
use daimyo_types::events::{CloudEvent, TASK_EVENT_V1, TASK_STATE_V1};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::session::SessionState;
use daimyo_types::task::TaskState;

/// The bucket the dev stack exposes.
const BUCKET: &str = "daimyo-dev";

/// The storage configuration of the dev stack.
fn storage() -> StorageConfig {
    StorageConfig::from_env()
}

/// The archive and its stores, pointed at the dev bucket.
fn archive() -> TaskArchive {
    TaskArchive::new(ObjectStores::new(&storage()))
}

/// A task record for `task`, created two minutes ago.
fn record(task: TaskId, grants: Vec<ArchivedGrant>) -> TaskRecord {
    let created_at = Utc::now() - ChronoDuration::minutes(2);
    TaskRecord {
        task: task.clone(),
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("marrow").unwrap(),
        operation: "shape".parse().unwrap(),
        state: TaskState::Succeeded,
        failure_reason: None,
        revision: ArchivedRevision {
            id: RevisionId::new("r-3").unwrap(),
            content_hash: "b".repeat(64),
        },
        config: json!({"prompt": "shape the opportunity"}),
        input: json!({"opportunity": "0550"}),
        files: Vec::new(),
        result: Some(json!({"verdict": "go"})),
        blocked: None,
        grants,
        grades: Vec::new(),
        cost: Cost { usd: Some(0.42) },
        timings: Timings {
            created_at,
            ended_at: Some(created_at + ChronoDuration::minutes(2)),
            deadline: created_at + ChronoDuration::hours(1),
        },
    }
}

/// A `grants_issued` row of the kind the broker records; it carries no credential.
fn grant_row(name: &str, kind: &str) -> GrantRow {
    GrantRow {
        id: format!("grant-{name}"),
        workload: daimyo_types::workload::Workload::Task(TaskId::generate()),
        name: name.to_owned(),
        kind: kind.to_owned(),
        external_ref: Some(format!("key-{name}")),
        expires_at: Utc::now() + ChronoDuration::hours(1),
        revoked_at: None,
    }
}

/// The task's state and progress events.
fn events(task: &TaskId) -> Vec<CloudEvent> {
    let subject = format!("agents/marrow/tasks/{task}");
    vec![
        CloudEvent::new(
            "/orgs/seven30/projects/marrow",
            subject.clone(),
            TASK_STATE_V1,
            1,
            json!({"state": "running"}),
        ),
        CloudEvent::new(
            "/orgs/seven30/projects/marrow",
            subject.clone(),
            TASK_EVENT_V1,
            2,
            json!({"text": "shaping"}),
        ),
        CloudEvent::new(
            "/orgs/seven30/projects/marrow",
            subject,
            TASK_STATE_V1,
            3,
            json!({"state": "succeeded"}),
        ),
    ]
}

/// Reads an object back as JSON.
async fn read_json(key: &str) -> Value {
    let store = ObjectStores::new(&storage())
        .for_bucket(BUCKET)
        .expect("store");
    let bytes = store
        .get(&Path::from(key))
        .await
        .expect("object exists")
        .bytes()
        .await
        .expect("object body");
    serde_json::from_slice(&bytes).expect("valid json")
}

/// Whether an object exists.
async fn exists(key: &str) -> bool {
    let store = ObjectStores::new(&storage())
        .for_bucket(BUCKET)
        .expect("store");
    store.head(&Path::from(key)).await.is_ok()
}

/// Every object key under `prefix`, sorted.
async fn keys_under(prefix: &str) -> Vec<String> {
    use futures::StreamExt as _;

    let store = ObjectStores::new(&storage())
        .for_bucket(BUCKET)
        .expect("store");
    let mut keys = store
        .list(Some(&Path::from(prefix)))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|meta| meta.expect("listed object").location.to_string())
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

/// A byte stream over `chunks`.
fn body(
    chunks: Vec<Vec<u8>>,
) -> impl futures::Stream<Item = std::io::Result<Bytes>> + Send + Unpin {
    stream::iter(chunks.into_iter().map(|chunk| Ok(Bytes::from(chunk))))
}

#[tokio::test]
async fn write_lays_out_the_task_directory_and_keeps_grant_secrets_out() {
    let task = TaskId::generate();
    let archive = archive();
    let grants = vec![
        ArchivedGrant::from_row(&grant_row("models", "model")),
        ArchivedGrant::from_row(&grant_row("api", "daimyo_api")),
    ];
    let record = record(task.clone(), grants.clone());
    let reference = archive
        .write(BUCKET, &record, &events(&task))
        .await
        .expect("write");

    assert_eq!(reference.bucket, BUCKET);
    assert_eq!(reference.prefix, record.key().prefix());
    assert_eq!(
        keys_under(&reference.prefix).await,
        vec![
            reference.key("events.jsonl.zst"),
            reference.key("input.json"),
            reference.key("result.json"),
            reference.key("task.json"),
        ]
    );

    let task_json = read_json(&reference.key("task.json")).await;
    assert_eq!(task_json["task"], json!(task.to_string()));
    assert_eq!(task_json["org"], json!("seven30"));
    assert_eq!(task_json["operation"], json!("shape"));
    assert_eq!(task_json["state"], json!("succeeded"));
    assert_eq!(task_json["revision"]["id"], json!("r-3"));
    assert_eq!(task_json["revision"]["content_hash"], json!("b".repeat(64)));
    assert_eq!(
        task_json["config"],
        json!({"prompt": "shape the opportunity"})
    );
    assert_eq!(task_json["grants"], json!(grants));
    assert_eq!(task_json["cost"]["usd"], json!(0.42));
    assert_eq!(
        task_json["timings"]["created_at"],
        json!(record.timings.created_at)
    );
    assert_eq!(
        read_json(&reference.key("input.json")).await,
        json!({"opportunity": "0550"})
    );
    assert_eq!(
        read_json(&reference.key("result.json")).await,
        json!({"verdict": "go"})
    );

    // The task was issued grants that carry tokens; the archive must not.
    let issued = GrantsFile::new(
        daimyo_types::workload::Workload::Task(task.clone()),
        vec![IssuedGrant::Model {
            name: "models".to_owned(),
            upstream: "https://litellm.example.test".parse().unwrap(),
            token: SecretString::new("sk-do-not-archive"),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        }],
    );
    let archived = serde_json::to_string(&task_json).expect("json");
    let issued_json = serde_json::to_string(&issued).expect("json");
    assert!(
        !archived.contains("sk-do-not-archive"),
        "task.json must not carry a grant token"
    );
    assert!(!archived.contains("token"), "task.json has no token field");
    assert!(
        issued_json.contains("sk-do-not-archive"),
        "the issued grant does carry the token the archive must drop"
    );
}

#[tokio::test]
async fn events_are_one_cloud_event_per_line_in_order() {
    let task = TaskId::generate();
    let archive = archive();
    let record = record(task.clone(), vec![]);
    let reference = archive
        .write(BUCKET, &record, &events(&task))
        .await
        .expect("write");

    let stored = ObjectStores::new(&storage())
        .for_bucket(BUCKET)
        .expect("store")
        .get(&Path::from(reference.key("events.jsonl.zst")))
        .await
        .expect("object")
        .bytes()
        .await
        .expect("body");
    assert_eq!(&stored[..4], b"\x28\xb5\x2f\xfd", "stored zstd-compressed");
    let bytes = read_jsonl(
        &ObjectStores::new(&storage()),
        BUCKET,
        &reference.key("events.jsonl.zst"),
    )
    .await
    .expect("read")
    .expect("object");
    let text = String::from_utf8(bytes.to_vec()).expect("utf8");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3);
    let sequences: Vec<i64> = lines
        .iter()
        .map(|line| {
            serde_json::from_str::<Value>(line).expect("json")["sequence"]
                .as_i64()
                .expect("sequence")
        })
        .collect();
    assert_eq!(sequences, vec![1, 2, 3]);
}

#[tokio::test]
async fn a_closed_session_lays_out_its_record_and_transcript() {
    let session = daimyo_types::ids::SessionId::generate();
    let task = TaskId::generate();
    let created_at = Utc::now();
    let record = SessionRecord {
        session: session.clone(),
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("marrow").unwrap(),
        revision: RevisionId::new("r-1").unwrap(),
        turn_operation: OperationName::new("chat").unwrap(),
        owner: "user:shdrch".to_owned(),
        state: SessionState::Closed,
        workspace_ref: None,
        checkpoint: None,
        turns: vec![ArchivedTurn {
            turn: 1,
            task: task.clone(),
            state: TaskState::Succeeded,
            failure_reason: None,
            created_at,
            ended_at: Some(created_at),
        }],
        created_at,
        ended_at: Some(created_at),
    };
    let transcript = events(&task);
    let reference = archive()
        .write_session(BUCKET, &record, &transcript)
        .await
        .expect("write");

    assert_eq!(
        reference.prefix,
        format!(
            "sessions/marrow/marrow/{}/{session}",
            created_at.format("%Y/%m")
        )
    );
    assert_eq!(
        keys_under(&reference.prefix).await,
        vec![
            reference.key("session.json"),
            reference.key("transcript.jsonl.zst")
        ]
    );
    let stored = read_json(&reference.key("session.json")).await;
    assert_eq!(stored["state"], "closed");
    assert_eq!(stored["turns"][0]["turn"], 1);
    assert_eq!(stored["turns"][0]["task"], task.to_string());

    let bytes = read_jsonl(
        &ObjectStores::new(&storage()),
        BUCKET,
        &reference.key("transcript.jsonl.zst"),
    )
    .await
    .expect("read")
    .expect("object");
    let ids: Vec<String> = String::from_utf8(bytes.to_vec())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str::<CloudEvent>(line).expect("event").id)
        .collect();
    assert_eq!(
        ids,
        transcript
            .iter()
            .map(|event| event.id.clone())
            .collect::<Vec<_>>(),
        "the transcript is the events, one per line, in order"
    );
}

#[tokio::test]
async fn artifacts_round_trip_under_the_tasks_prefix() {
    let task = TaskId::generate();
    let archive = archive();
    let record = record(task.clone(), vec![]);
    let reference = archive
        .write(BUCKET, &record, &events(&task))
        .await
        .expect("write");
    let key = record.key();

    let stored = archive
        .put_artifact(
            BUCKET,
            &key,
            "report.v1.json",
            body(vec![b"{\"verdict\"".to_vec(), b":\"go\"}".to_vec()]),
            1024,
        )
        .await
        .expect("put");
    assert_eq!(
        stored,
        ArtifactRef {
            bucket: BUCKET.to_owned(),
            key: format!("{}/artifacts/report.v1.json", reference.prefix),
            size: 16,
        }
    );

    let mut fetched = Vec::new();
    let mut stream = archive
        .get_artifact(BUCKET, &key, "report.v1.json")
        .await
        .expect("get");
    use futures::StreamExt as _;
    while let Some(chunk) = stream.next().await {
        fetched.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(fetched, b"{\"verdict\":\"go\"}".to_vec());
}

#[tokio::test]
async fn artifact_names_outside_the_pattern_are_rejected() {
    let task = TaskId::generate();
    let archive = archive();
    let key = record(task, vec![]).key();
    for name in ["", "a b", "dir/name", "..", &"x".repeat(129), "unicode-ünï"] {
        let error = archive
            .put_artifact(BUCKET, &key, name, body(vec![b"x".to_vec()]), 1024)
            .await
            .expect_err("rejected");
        assert!(
            matches!(error, ArchiveError::InvalidName { .. }),
            "{name:?} must be rejected, got {error:?}"
        );
    }
    // None of the rejected names may have created an object.
    assert!(
        keys_under(&format!("{}/artifacts", key.prefix()))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn an_artifact_over_the_cap_leaves_no_object_behind() {
    let task = TaskId::generate();
    let archive = archive();
    let key = record(task.clone(), vec![]).key();

    // Small enough to be buffered, large enough to be over a 4-byte cap.
    let error = archive
        .put_artifact(
            BUCKET,
            &key,
            "small.bin",
            body(vec![b"0123456789".to_vec()]),
            4,
        )
        .await
        .expect_err("over the cap");
    assert!(matches!(error, ArchiveError::TooLarge), "got {error:?}");
    assert!(
        !exists(&format!("{}/artifacts/small.bin", key.prefix())).await,
        "no object may be committed"
    );

    // Larger than the 8 MiB write buffer, so the upload is multipart and the
    // abort has to drop the uncommitted parts.
    let chunk = vec![7u8; 1024 * 1024];
    let error = archive
        .put_artifact(
            BUCKET,
            &key,
            "large.bin",
            body(vec![chunk.clone(); 9]),
            8 * 1024 * 1024,
        )
        .await
        .expect_err("over the cap");
    assert!(matches!(error, ArchiveError::TooLarge), "got {error:?}");
    assert!(
        !exists(&format!("{}/artifacts/large.bin", key.prefix())).await,
        "an aborted multipart upload must leave no object"
    );
}

#[tokio::test]
async fn a_missing_artifact_is_a_store_error() {
    let task = TaskId::generate();
    let archive = archive();
    let key = record(task, vec![]).key();
    let result = archive.get_artifact(BUCKET, &key, "nope.bin").await;
    assert!(
        matches!(result, Err(ArchiveError::Store(_))),
        "a missing artifact must surface as a store error"
    );
}

/// An archive written before compression holds plain `.jsonl`; reading the
/// compressed key finds it, so old archives stay readable (§15.1).
#[tokio::test]
async fn read_jsonl_falls_back_to_an_archive_written_before_compression() {
    let stores = ObjectStores::new(&storage());
    let key = format!("legacy/{}/events.jsonl", TaskId::generate());
    stores
        .for_bucket(BUCKET)
        .expect("store")
        .put(
            &Path::from(key.as_str()),
            Bytes::from_static(b"{\"a\":1}\n").into(),
        )
        .await
        .expect("put");
    let read = read_jsonl(&stores, BUCKET, &format!("{key}.zst"))
        .await
        .expect("read");
    assert_eq!(read.as_deref(), Some(&b"{\"a\":1}\n"[..]));
    let missing = read_jsonl(&stores, BUCKET, "legacy/none/events.jsonl.zst")
        .await
        .expect("read");
    assert_eq!(missing, None);
}

#[tokio::test]
async fn presigned_put_and_get_round_trip_a_session_workspace() {
    use std::time::Duration;

    use daimyo_archive::{DEFAULT_PRESIGN_TTL, SessionWorkspace, session_workspace_key};

    let session = ulid::Ulid::generate().to_string();
    let key = session_workspace_key("marrow", "notes", &session, 1);
    let workspace = SessionWorkspace::new(ObjectStores::new(&storage()));
    let put = workspace
        .presign_put(BUCKET, &key, DEFAULT_PRESIGN_TTL)
        .await
        .unwrap();
    let body = b"workspace-bytes";
    let response = reqwest::Client::new()
        .put(put)
        .body(body.to_vec())
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "{}", response.status());

    let get = workspace
        .presign_get(BUCKET, &key, Duration::from_secs(60))
        .await
        .unwrap();
    let fetched = reqwest::Client::new().get(get).send().await.unwrap();
    assert_eq!(fetched.bytes().await.unwrap().as_ref(), body);

    let store = ObjectStores::new(&storage()).for_bucket(BUCKET).unwrap();
    store.delete(&Path::from(key)).await.unwrap();
}

#[tokio::test]
async fn a_key_outside_sessions_is_not_presigned() {
    use std::time::Duration;

    use daimyo_archive::SessionWorkspace;

    let workspace = SessionWorkspace::new(ObjectStores::new(&storage()));
    let error = workspace
        .presign_put(BUCKET, "tasks/not/a/session", Duration::from_secs(60))
        .await
        .unwrap_err();
    assert!(matches!(error, ArchiveError::InvalidKey { .. }));
}
