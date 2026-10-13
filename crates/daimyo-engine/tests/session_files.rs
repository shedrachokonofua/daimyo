//! Session workspace file tests (§11a): hot from the live pod, cold from
//! the journal, path rules and owner authorization.
//!
//! These need the dev stack (postgres + SeaweedFS), like the other session
//! tests: each migrates its own database, journals under a unique session
//! prefix in the dev bucket, and drives a [`FakeBackend`] plus a live-pod
//! reader double (the launcher/exec test double for this seam).

use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::session::workspace::{
    LiveWorkspace, WorkspaceEntry, WorkspaceEntryKind, WorkspaceSource,
};
use daimyo_engine::session::{CreateSession, Sessions};
use daimyo_engine::{AuthzSource, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec,
};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "marrow";
const AGENT: &str = "marrow";
const BUCKET: &str = "daimyo-dev";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack"))
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

async fn fresh_database() -> String {
    let base = base_url();
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut conn = PgConnection::connect(&base).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut conn)
        .await
        .expect("create database");
    conn.close().await.expect("close");
    url_for(&base, "daimyo", &name)
}

struct Baseline(Arc<Authorizer>);
#[async_trait]
impl AuthzSource for Baseline {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

/// A live-pod reader double: serves an in-memory map, or fails on demand
/// (to prove the journal fallback). Calls are recorded.
#[derive(Default)]
struct LiveDouble {
    files: Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
    fail: Mutex<bool>,
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl LiveWorkspace for LiveDouble {
    async fn write_file(
        &self,
        _org: &OrgName,
        _handle: &Value,
        _session: &str,
        relative: &str,
        mut contents: daimyo_engine::session::workspace::ByteStream,
    ) -> Result<(), Problem> {
        use futures::StreamExt;
        self.calls.lock().push(format!("write:{relative}"));
        let mut bytes = Vec::new();
        while let Some(chunk) = contents.next().await {
            bytes.extend_from_slice(&chunk.map_err(Problem::from)?);
        }
        self.files.lock().insert(relative.to_owned(), bytes);
        Ok(())
    }

    async fn read_file(
        &self,
        _org: &OrgName,
        _handle: &Value,
        _session: &str,
        relative: &str,
    ) -> Result<Vec<u8>, Problem> {
        self.calls.lock().push(format!("read:{relative}"));
        if *self.fail.lock() {
            return Err(
                Problem::new(ProblemKind::Unavailable).with_detail("the pod is unreachable")
            );
        }
        self.files.lock().get(relative).cloned().ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("path {relative} not found"))
        })
    }

    async fn archive(
        &self,
        _org: &OrgName,
        _handle: &Value,
        _session: &str,
        _relative: Option<&str>,
    ) -> Result<Vec<u8>, Problem> {
        if *self.fail.lock() {
            return Err(Problem::new(ProblemKind::Unavailable));
        }
        Ok(b"live-tar".to_vec())
    }

    async fn list(
        &self,
        _org: &OrgName,
        _handle: &Value,
        _session: &str,
        _relative: Option<&str>,
        _recursive: bool,
    ) -> Result<Vec<WorkspaceEntry>, Problem> {
        if *self.fail.lock() {
            return Err(Problem::new(ProblemKind::Unavailable));
        }
        Ok(self
            .files
            .lock()
            .keys()
            .map(|path| WorkspaceEntry {
                path: path.clone(),
                kind: WorkspaceEntryKind::File,
                size: 3,
                modified: None,
                target: None,
            })
            .collect())
    }
}

struct Harness {
    owner_url: String,
    deps: Arc<EngineDeps>,
    org: OrgName,
    live: Arc<LiveDouble>,
}

impl Harness {
    async fn new() -> Self {
        let owner_url = fresh_database().await;
        Store::migrate(&owner_url).await.expect("migrate");
        let store = Store::connect(
            &url_for(
                &owner_url,
                "daimyo_api",
                owner_url.rsplit('/').next().unwrap(),
            ),
            &owner_url,
        )
        .await
        .expect("connect");
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();
        let mut spec = serde_json::to_value(OrgSpec {
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: "seven30-tasks".to_owned(),
            },
            quotas: Quotas {
                concurrent_tasks: Some(10),
                concurrent_sandboxes: None,
                concurrent_sessions: Some(5),
            },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage {
                bucket: BUCKET.to_owned(),
            },
            secrets: daimyo_types::crd::Secrets {
                openbao_path: "orgs/seven30".to_owned(),
            },
            webhooks: Vec::new(),
            git: None,
            tool_policies: Vec::new(),
        })
        .unwrap();
        if let Some(object) = spec.as_object_mut() {
            object.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed(&mut conn, &org, &project).await;
        conn.close().await.expect("close");
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(daimyo_broker::LiteLlm::new(
                Url::parse("http://127.0.0.1:4000").unwrap(),
                daimyo_broker::SecretString::new("sk-dev"),
            )),
            issuer,
            BrokerConfig::new(
                Url::parse("http://litellm.test").unwrap(),
                Url::parse("http://daimyo.test").unwrap(),
                Url::parse("http://git.test").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let live = Arc::new(LiveDouble::default());
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).expect("baseline")))),
            cfg: EngineConfig {
                replica_id: format!("test-{}", ulid::Ulid::generate()),
                ..EngineConfig::default()
            },
            sandbox: None,
            workflow: None,
        });
        Self {
            owner_url,
            deps,
            org,
            live,
        }
    }

    fn sessions(&self) -> Sessions {
        Sessions::new(self.deps.clone()).with_live_workspace(self.live.clone())
    }

    fn principal(&self, id: &str) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: id.to_owned(),
            groups: Vec::new(),
        }
    }

    async fn create(&self) -> daimyo_engine::session::SessionView {
        self.sessions()
            .create(
                &self.principal("shdrch"),
                &CreateSession {
                    org: self.org.clone(),
                    project: ProjectName::new(PROJECT).unwrap(),
                    agent: AgentName::new(AGENT).unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    idle_ttl: None,
                    max_lifetime: None,
                    message: None,
                    idempotency_key: ulid::Ulid::generate().to_string(),
                    trigger: daimyo_types::task::TriggerKind::Api,
                    outcome: None,
                },
            )
            .await
            .expect("created")
    }

    async fn set_state(&self, id: &SessionId, state: &str, handle: Option<Value>) {
        let mut conn = PgConnection::connect(&self.owner_url)
            .await
            .expect("connect");
        sqlx::query("UPDATE sessions SET state = $2, pod_handle = $3 WHERE id = $1")
            .bind(id.as_str())
            .bind(state)
            .bind(handle)
            .execute(&mut conn)
            .await
            .expect("state");
        conn.close().await.expect("close");
    }
}

async fn seed(conn: &mut PgConnection, org: &OrgName, project: &ProjectName) {
    let compiled = daimyo_config::CompiledRevision {
        image: "registry.example/marrow@sha256:4f".to_owned(),
        harness: None,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".into(),
            memory: "2Gi".into(),
            workspace: "4Gi".into(),
        },
        grants: vec![GrantSpec {
            name: "models".into(),
            model: Some(ModelGrant {
                models: vec!["marrow-author".into()],
                budget_usd: Some(5.0),
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".into(),
            version: 7,
        }),
        config_contents: json!({}),
        content_hash: "hash".into(),
        memory: Vec::new(),
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            project: project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some(compiled.image.clone()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: Default::default(),
            sessions: Some(SessionsSpec {
                enabled: true,
                idle_ttl: Some(daimyo_types::crd::Duration::parse("600s").unwrap()),
                max_lifetime: Some(daimyo_types::crd::Duration::parse("86400s").unwrap()),
            }),
            memory: Vec::new(),
        })
        .unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        AGENT,
        "r-1",
        "hash",
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
}

fn pack_journal(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
    {
        let mut builder = tar::Builder::new(&mut encoder);
        for (path, bytes) in files {
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(bytes.len() as u64);
            builder
                .append_data(&mut header, path, std::io::Cursor::new(*bytes))
                .unwrap();
        }
        builder.finish().unwrap();
    }
    encoder.finish().unwrap()
}

/// `pack_journal` plus a `link.txt -> keep.txt` symlink entry.
fn pack_journal_linked(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
    {
        let mut builder = tar::Builder::new(&mut encoder);
        for (path, bytes) in files {
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(bytes.len() as u64);
            builder
                .append_data(&mut header, path, std::io::Cursor::new(*bytes))
                .unwrap();
        }
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_mode(0o777);
        header.set_size(0);
        header.set_link_name("keep.txt").unwrap();
        builder
            .append_data(&mut header, "link.txt", std::io::empty())
            .unwrap();
        builder.finish().unwrap();
    }
    encoder.finish().unwrap()
}

/// Journals base (turn 1) + increment (turn 2: keep.txt modified, gone.txt
/// deleted) for the session, with the existing journal object code.
async fn seed_journal(session: &SessionId) {
    use sha2::{Digest, Sha256};
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let prefix = daimyo_archive::journal::session_prefix(PROJECT, AGENT, session.as_str());
    let base = pack_journal_linked(&[("keep.txt", b"v1"), ("gone.txt", b"old")]);
    let inc = pack_journal(&[("keep.txt", b"v2-longer")]);
    let state =
        |key: &str, bytes: &[u8], deleted: Vec<String>| daimyo_archive::journal::StateObject {
            key: key.to_owned(),
            bytes: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            turn: None,
            deleted,
        };
    let base_key = format!("{prefix}state/base-1.tar.zst");
    let inc_key = format!("{prefix}state/inc-1-1.tar.zst");
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &base_key,
        bytes::Bytes::from(base.clone()),
    )
    .await
    .unwrap();
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &inc_key,
        bytes::Bytes::from(inc.clone()),
    )
    .await
    .unwrap();
    let manifest = daimyo_archive::journal::Manifest {
        version: daimyo_archive::journal::MANIFEST_VERSION,
        last_sequence: 2,
        segments: Vec::new(),
        chains: vec![daimyo_archive::journal::Chain {
            generation: 1,
            base: state(&base_key, &base, Vec::new()),
            increments: vec![state(&inc_key, &inc, vec!["gone.txt".to_owned()])],
        }],
        updated: "2026-10-13T00:00:00Z".to_owned(),
    };
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &format!("{prefix}manifest.json"),
        bytes::Bytes::from(serde_json::to_vec(&manifest).unwrap()),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn hot_reads_from_the_live_pod_and_falls_back_to_the_journal() {
    let harness = Harness::new().await;
    let sessions = harness.sessions();
    let owner = harness.principal("shdrch");
    let created = harness.create().await;
    assert_eq!(created.state, SessionState::Hot);
    // The supervisor would store the pod handle; simulate its launch.
    harness
        .set_state(
            &created.id,
            "hot",
            Some(json!({"namespace": "seven30-tasks", "pod": "task-x"})),
        )
        .await;
    harness
        .live
        .files
        .lock()
        .insert("notes.txt".to_owned(), b"live".to_vec());

    let file = sessions
        .read_workspace_file(&owner, &created.id, "notes.txt")
        .await
        .expect("live read");
    assert_eq!(file.source, WorkspaceSource::Live);
    assert_eq!(file.bytes, b"live");
    assert_eq!(file.synced_at, None);

    // The same session, journaled: when the pod read fails it falls back.
    seed_journal(&created.id).await;
    *harness.live.fail.lock() = true;
    let file = sessions
        .read_workspace_file(&owner, &created.id, "keep.txt")
        .await
        .expect("journal fallback");
    assert_eq!(file.source, WorkspaceSource::Journal);
    assert_eq!(file.bytes, b"v2-longer");
    assert!(file.synced_at.is_some());

    // Cold: the journal only.
    harness.set_state(&created.id, "cold", None).await;
    *harness.live.fail.lock() = false;
    let calls_before = harness.live.calls.lock().len();
    let file = sessions
        .read_workspace_file(&owner, &created.id, "keep.txt")
        .await
        .expect("cold read");
    assert_eq!(file.source, WorkspaceSource::Journal);
    assert_eq!(
        harness.live.calls.lock().len(),
        calls_before,
        "a cold read never touches the pod"
    );

    // Deleted in turn 2: 404. Traversal: 422. Non-owner: forbidden.
    let gone = sessions
        .read_workspace_file(&owner, &created.id, "gone.txt")
        .await
        .expect_err("deleted");
    assert_eq!(gone.kind, ProblemKind::NotFound);
    // A symlink in the journal is not a regular file: 422, like the live
    // path's non-regular-file answer, and it lists as a symlink.
    let link = sessions
        .read_workspace_file(&owner, &created.id, "link.txt")
        .await
        .expect_err("symlink");
    assert_eq!(link.kind, ProblemKind::InvalidInput);
    let listing = sessions
        .list_workspace(&owner, &created.id, None, true)
        .await
        .expect("listing with link");
    let link_entry = listing
        .entries
        .iter()
        .find(|e| e.path == "link.txt")
        .expect("the link lists");
    assert_eq!(link_entry.kind, WorkspaceEntryKind::Symlink);
    assert_eq!(link_entry.target.as_deref(), Some("keep.txt"));
    let escape = sessions
        .read_workspace_file(&owner, &created.id, "../secret")
        .await
        .expect_err("traversal");
    assert_eq!(escape.kind, ProblemKind::InvalidInput);
    let absolute = sessions
        .read_workspace_file(&owner, &created.id, "/etc/passwd")
        .await
        .expect_err("absolute");
    assert_eq!(absolute.kind, ProblemKind::InvalidInput);
    let stranger = sessions
        .read_workspace_file(&harness.principal("bob"), &created.id, "keep.txt")
        .await
        .expect_err("non-owner");
    assert_eq!(stranger.kind, ProblemKind::PolicyDenied);

    // Listing and archive from the journal.
    let listing = sessions
        .list_workspace(&owner, &created.id, None, true)
        .await
        .expect("listing");
    assert_eq!(listing.source, WorkspaceSource::Journal);
    let paths: Vec<&str> = listing.entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(paths, vec!["keep.txt", "link.txt"]);
    let archive = sessions
        .workspace_archive(&owner, &created.id, None)
        .await
        .expect("archive");
    assert_eq!(archive.source, WorkspaceSource::Journal);
    assert!(!archive.bytes.is_empty());

    // Silence the unused-duration warning path: the harness polls nothing.
    let _ = Duration::from_secs(0);
}

fn write_body() -> daimyo_engine::session::workspace::ByteStream {
    Box::pin(futures::stream::iter([
        Ok(bytes::Bytes::from_static(b"new ")),
        Ok(bytes::Bytes::from_static(b"bytes")),
    ]))
}

#[tokio::test]
async fn writes_use_the_hot_pod_and_restart_activity() {
    let harness = Harness::new().await;
    let sessions = harness.sessions();
    let owner = harness.principal("shdrch");
    let created = harness.create().await;
    harness
        .set_state(
            &created.id,
            "hot",
            Some(json!({"namespace": "seven30-tasks", "pod": "task-x"})),
        )
        .await;
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '1 minute' WHERE id = $1")
        .bind(created.id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let before = daimyo_store::sessions::get(&mut conn, &created.id)
        .await
        .unwrap()
        .unwrap()
        .last_activity_at;
    sessions
        .write_workspace_file(&owner, &created.id, "notes/new.txt", write_body())
        .await
        .unwrap();
    let after = daimyo_store::sessions::get(&mut conn, &created.id)
        .await
        .unwrap()
        .unwrap()
        .last_activity_at;
    assert!(after > before, "writes restart the idle timer");
    let file = sessions
        .read_workspace_file(&owner, &created.id, "notes/new.txt")
        .await
        .unwrap();
    assert_eq!(file.bytes, b"new bytes");
    assert_eq!(file.source, WorkspaceSource::Live);
    for path in ["../secret", "/etc/passwd"] {
        assert_eq!(
            sessions
                .write_workspace_file(&owner, &created.id, path, write_body())
                .await
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
    }
    assert_eq!(
        sessions
            .write_workspace_file(
                &harness.principal("bob"),
                &created.id,
                "notes/new.txt",
                write_body()
            )
            .await
            .unwrap_err()
            .kind,
        ProblemKind::PolicyDenied
    );
    let calls_before = harness.live.calls.lock().len();
    harness.set_state(&created.id, "cold", None).await;
    let cold = sessions
        .write_workspace_file(&owner, &created.id, "notes/new.txt", write_body())
        .await
        .unwrap_err();
    assert_eq!(cold.status(), 409);
    assert!(cold.detail.unwrap().contains(":warm"));
    harness.set_state(&created.id, "closed", None).await;
    assert_eq!(
        sessions
            .write_workspace_file(&owner, &created.id, "notes/new.txt", write_body())
            .await
            .unwrap_err()
            .status(),
        409
    );
    assert_eq!(
        harness.live.calls.lock().len(),
        calls_before,
        "rejected writes never reach the pod"
    );
}

#[tokio::test]
async fn an_upload_that_loses_its_pod_never_reports_success() {
    let harness = Harness::new().await;
    let sessions = harness.sessions();
    let owner = harness.principal("shdrch");
    let created = harness.create().await;
    // Mutating the row while consuming the body also proves the admission
    // transaction has released its row lock before streaming starts.
    for (state, handle) in [
        ("cold", None),
        (
            "hot",
            Some(json!({"namespace": "seven30-tasks", "pod": "replacement"})),
        ),
    ] {
        harness
            .set_state(
                &created.id,
                "hot",
                Some(json!({"namespace": "seven30-tasks", "pod": "original"})),
            )
            .await;
        let url = harness.owner_url.clone();
        let id = created.id.clone();
        let body = Box::pin(futures::stream::once(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            sqlx::query("UPDATE sessions SET state = $2, pod_handle = $3 WHERE id = $1")
                .bind(id.as_str())
                .bind(state)
                .bind(handle)
                .execute(&mut conn)
                .await
                .unwrap();
            Ok(bytes::Bytes::from_static(b"late bytes"))
        }));
        let problem = tokio::time::timeout(
            Duration::from_secs(5),
            sessions.write_workspace_file(&owner, &created.id, "late.txt", body),
        )
        .await
        .expect("streaming holds no admission lock")
        .unwrap_err();
        assert_eq!(problem.status(), 409);
        assert!(problem.detail.unwrap().contains(":warm"));
    }
}
