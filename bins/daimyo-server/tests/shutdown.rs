//! The real `daimyo-server serve`, signalled while a session's event stream is
//! open and a request is stalled holding a database connection (needs
//! PostgreSQL, NATS and S3).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use daimyo_identity::{LocalSigner, Signer};
use daimyo_store::Store;
use daimyo_types::ids::{OrgName, SessionId};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, PgConnection};

const ORG: &str = "shutdown";
const PROJECT: &str = "marrow";
const AGENT: &str = "echo";

/// A step that outlasts this has hung.
const PATIENCE: Duration = Duration::from_secs(60);

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let mut word = [0; 4];
        word[1..=chunk.len()].copy_from_slice(chunk);
        let word = u32::from_be_bytes(word);
        for i in 0..=chunk.len() {
            out.push(char::from(ALPHABET[(word >> (18 - 6 * i)) as usize & 63]));
        }
    }
    out
}

/// An OIDC issuer both servers trust, so one token works on each.
async fn issuer() -> (String, String) {
    let org = OrgName::new(ORG).unwrap();
    let signer = LocalSigner::generate([org.clone()]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let discovery = json!({ "issuer": url, "jwks_uri": format!("{url}/jwks.json") });
    let jwks = signer.jwks(&org).await.unwrap();
    let app = axum::Router::new()
        .route(
            "/.well-known/openid-configuration",
            axum::routing::get(move || async move { axum::Json(discovery) }),
        )
        .route(
            "/jwks.json",
            axum::routing::get(move || async move { axum::Json(jwks) }),
        );
    tokio::spawn(async move { axum::serve(listener, app).await });

    let header = json!({ "alg": "ES256", "kid": signer.kid(&org).await.unwrap(), "typ": "JWT" });
    let claims = json!({
        "iss": url,
        "sub": "alice",
        "aud": "daimyo",
        "preferred_username": "alice",
        "exp": chrono::Utc::now().timestamp() + 3600,
    });
    let input = format!(
        "{}.{}",
        base64url(header.to_string().as_bytes()),
        base64url(claims.to_string().as_bytes())
    );
    let (_, signature) = signer.sign_es256(&org, input.as_bytes()).await.unwrap();
    (url, format!("{input}.{}", base64url(&signature)))
}

/// One org, with a ready agent that takes sessions.
async fn seed(store: &Store, issuer: &str) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = store.org_tx(&org).await.unwrap();
    daimyo_store::orgs::upsert(
        &mut tx,
        ORG,
        &json!({
            "issuers": [{
                "issuer": issuer,
                "audiences": ["daimyo"],
                "principal": { "claim": "preferred_username", "prefix": "user:" },
            }],
            "namespaces": { "config": "org-shutdown", "tasks": "shutdown-tasks" },
            "storage": { "bucket": "daimyo-dev" },
            "secrets": { "openbaoPath": "kv/daimyo/shutdown" },
        }),
        1,
    )
    .await
    .unwrap();
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .unwrap();
    let operations = json!([{ "name": "say", "inputSchema": { "type": "object" }, "outputSchema": { "type": "object" } }]);
    let resources = json!({ "cpu": "1", "memory": "1Gi", "workspace": "1Gi" });
    let config = json!({ "bundle": "echo", "version": 1 });
    let mut spec_operations = operations.clone();
    spec_operations[0]["deadline"] = json!("1h");
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &json!({
            "project": PROJECT,
            "contract": "v1",
            "image": "registry.example/echo@sha256:4f",
            "resources": resources,
            "operations": spec_operations,
            "config": config,
            "sessions": { "enabled": true },
        }),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    daimyo_store::revisions::insert(
        &mut tx,
        ORG,
        AGENT,
        "r-1",
        "hash",
        &json!({
            "image": "registry.example/echo@sha256:4f",
            "contract": "v1",
            "operations": operations,
            "resources": resources,
            "grants": [], "sandboxes": [], "calls": [],
            "config": config,
            "configContents": {},
            "contentHash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        }),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

/// A `daimyo-server serve` process.
struct Server {
    child: Child,
    url: String,
    log: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_address() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

impl Server {
    async fn start(database: &str, name: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let (listen, metrics) = (free_address(), free_address());
        let dev = std::fs::read_to_string(root.join("deploy/dev/daimyo.toml")).unwrap();
        let admin = "postgres://daimyo:daimyo@localhost:5432/daimyo";
        let api = database.replace("daimyo:daimyo@", "daimyo_api:daimyo@");
        let engine = database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@");
        let config = dev
            .replace(
                &format!("ownerUrl = \"{admin}\""),
                &format!("ownerUrl = \"{database}\""),
            )
            .replace(&admin.replace("daimyo:", "daimyo_api:"), &api)
            .replace(&admin.replace("daimyo:", "daimyo_engine:"), &engine)
            .replace(
                "nats://localhost:4222",
                &env("DAIMYO_TEST_NATS_URL", "nats://localhost:4222"),
            )
            .replace(
                "http://localhost:9000",
                &env("DAIMYO_TEST_S3_URL", "http://localhost:9000"),
            )
            .replace(
                "listen = \"127.0.0.1:8080\"",
                &format!("listen = \"{listen}\"\nmetricsListen = \"{metrics}\""),
            );
        let config = format!("{config}\n[launcher]\nkind = \"fake\"\nsidecarImage = \"sidecar\"\n");
        let id = daimyo_types::ids::TaskId::generate();
        let config_path = dir.join(format!("{name}-{id}.toml"));
        std::fs::write(&config_path, config).unwrap();
        let log = dir.join(format!("{name}-{id}.log"));
        let out = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_daimyo-server"))
            .current_dir(&root)
            .arg("--config")
            .arg(&config_path)
            .args(["serve", "--roles", "api,engine"])
            // No cluster: these roles need none.
            .env("KUBECONFIG", "/dev/null")
            .env_remove("KUBERNETES_SERVICE_HOST")
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            url: format!("http://{listen}"),
            log,
        };
        let started = Instant::now();
        while tokio::net::TcpStream::connect(&listen).await.is_err() {
            assert!(
                server.child.try_wait().unwrap().is_none() && started.elapsed() < PATIENCE,
                "the server did not start:\n{}",
                server.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        server
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// Sends SIGTERM and returns how the process exited, within `limit`.
    async fn terminate(&mut self, limit: Duration) -> ExitStatus {
        let signalled = Instant::now();
        let sent = Command::new("sh")
            .args(["-c", &format!("kill -TERM {}", self.child.id())])
            .status()
            .unwrap();
        assert!(sent.success());
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                signalled.elapsed() < limit,
                "the server still runs {limit:?} after SIGTERM:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// An open `text/event-stream`, read frame by frame.
struct Events {
    response: reqwest::Response,
    buffered: Vec<u8>,
}

impl Events {
    async fn open(server: &Server, token: &str, session: &str, last_id: i64) -> Self {
        let response = reqwest::Client::new()
            .get(format!("{}/v1/sessions/{session}/events", server.url))
            .bearer_auth(token)
            .header("last-event-id", last_id)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success(), "{}", response.status());
        Self {
            response,
            buffered: Vec::new(),
        }
    }

    /// The next durable event's id and type, or how the stream ended.
    async fn next(&mut self) -> Result<(i64, String), Option<reqwest::Error>> {
        loop {
            while let Some(end) = self.buffered.windows(2).position(|pair| pair == b"\n\n") {
                let frame: Vec<u8> = self.buffered.drain(..end + 2).collect();
                let frame = String::from_utf8(frame).unwrap();
                let field = |name| frame.lines().find_map(|line: &str| line.strip_prefix(name));
                if let Some(id) = field("id: ") {
                    return Ok((id.parse().unwrap(), field("event: ").unwrap().to_owned()));
                }
            }
            let chunk = tokio::time::timeout(PATIENCE, self.response.chunk())
                .await
                .expect("the stream sends or ends");
            match chunk {
                Ok(Some(bytes)) => self.buffered.extend_from_slice(&bytes),
                Ok(None) => return Err(None),
                Err(error) => return Err(Some(error)),
            }
        }
    }
}

async fn post(server: &Server, token: &str, path: &str, key: &str, body: Value) -> Value {
    let response = reqwest::Client::new()
        .post(format!("{}{path}", server.url))
        .bearer_auth(token)
        .header("idempotency-key", key)
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{status}: {body}");
    body
}

/// Sends one message and waits until its turn has ended.
async fn turn(server: &Server, token: &str, session: &str, key: &str) {
    let sent = post(
        server,
        token,
        &format!("/v1/sessions/{session}/messages"),
        key,
        json!({ "input": { "text": key } }),
    )
    .await;
    let task = sent["task"]["id"].as_str().expect("a turn starts");
    let started = Instant::now();
    loop {
        let doc: Value = reqwest::Client::new()
            .get(format!("{}/v1/tasks/{task}", server.url))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if doc["state"] == "succeeded" {
            return;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "the turn did not succeed: {doc}\n{}",
            server.log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The ids of the session's durable events after `after`.
async fn logged(store: &Store, session: &str, after: i64) -> Vec<i64> {
    let session: SessionId = session.parse().unwrap();
    let (closed, events) = daimyo_engine::session::session_log_page(store, &session, after, 500)
        .await
        .unwrap();
    assert!(!closed, "the session stays open");
    events.iter().map(|event| event.sequence).collect()
}

#[tokio::test]
async fn sigterm_ends_open_streams_and_stalled_requests_and_frees_the_database() {
    let admin = env(
        "DAIMYO_TEST_DATABASE_URL",
        "postgres://daimyo:daimyo@localhost:5432/daimyo",
    );
    let database = daimyo_store::create_test_database(&admin).await.unwrap();
    let store = Store::connect(
        &database.replace("daimyo:daimyo@", "daimyo_api:daimyo@"),
        &database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@"),
    )
    .await
    .unwrap();
    let (issuer, token) = issuer().await;
    seed(&store, &issuer).await;
    store.close().await;

    let mut server = Server::start(&database, "first").await;
    let session = post(
        &server,
        &token,
        &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions"),
        "open",
        json!({ "operation": "say" }),
    )
    .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut events = Events::open(&server, &token, &session, 0).await;
    turn(&server, &token, &session, "before").await;
    let (mut last_id, _) = events.next().await.expect("the turn is logged");

    // The test holds a table the stalled request reads.
    let mut blocker = PgConnection::connect(&database).await.unwrap();
    let mut observer = PgConnection::connect(&database).await.unwrap();
    blocker
        .execute("BEGIN; LOCK TABLE schedules IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let stalled = tokio::spawn(
        reqwest::Client::new()
            .get(format!("{}/v1/orgs/{ORG}/schedules", server.url))
            .bearer_auth(&token)
            .send(),
    );
    let started = Instant::now();
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = 'schedules'::regclass",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        if waiting > 0 {
            break;
        }
        assert!(started.elapsed() < PATIENCE, "the request never stalled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The client keeps reading, so only the server can end the stream.
    let stream = tokio::spawn(async move {
        loop {
            match events.next().await {
                Ok((id, kind)) => {
                    assert!(!kind.ends_with(".closed"), "{kind}");
                    last_id = id;
                }
                Err(end) => return (last_id, end),
            }
        }
    });
    let signalled = Instant::now();
    let status = server.terminate(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0), "{}", server.log());

    let own: Vec<i32> = vec![
        sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut blocker)
            .await
            .unwrap(),
        sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut observer)
            .await
            .unwrap(),
    ];
    loop {
        let left: Vec<String> = sqlx::query_scalar(
            "SELECT concat_ws(' ', usename, state, wait_event_type, query) FROM pg_stat_activity \
             WHERE datname = current_database() AND backend_type = 'client backend' \
             AND pid <> ALL($1)",
        )
        .bind(&own)
        .fetch_all(&mut observer)
        .await
        .unwrap();
        if left.is_empty() {
            break;
        }
        assert!(
            signalled.elapsed() < Duration::from_secs(10),
            "database sessions outlived the server: {left:#?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (last_id, end) = stream.await.unwrap();
    assert!(end.is_some(), "the stream ended as if it were complete");
    let cut = stalled.await.unwrap().expect("the request is answered");
    assert_eq!(cut.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let log = server.log();
    assert!(log.contains("shutdown deadline passed"), "{log}");
    assert!(log.contains("shutdown complete"), "{log}");
    assert!(log.contains("\"elapsed_ms\":"), "{log}");
    blocker.execute("ROLLBACK").await.unwrap();

    // The same client resumes on another server.
    let second = Server::start(&database, "second").await;
    let mut events = Events::open(&second, &token, &session, last_id).await;
    turn(&second, &token, &session, "after").await;
    let store = Store::connect(
        &database.replace("daimyo:daimyo@", "daimyo_api:daimyo@"),
        &database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@"),
    )
    .await
    .unwrap();
    let expected = logged(&store, &session, last_id).await;
    assert!(!expected.is_empty());
    let mut received = Vec::new();
    while received.len() < expected.len() {
        received.push(events.next().await.expect("the stream resumes").0);
    }
    assert_eq!(received, expected);
}
