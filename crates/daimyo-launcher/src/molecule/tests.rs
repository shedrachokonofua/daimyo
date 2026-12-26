//! Tests of the molecule runner-pool client and backend against an
//! in-process fake runner bound to `127.0.0.1:0` (so discovery is real DNS
//! resolution of the literal address, at the fake's bound port).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::Runtime;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use daimyo_types::crd::Resources;
use daimyo_types::grants::GrantsFile;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use serde_json::{Value, json};

use super::*;

pub(crate) const TASK: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
pub(crate) const TOKEN: &str = "runner-token";
const BOOT: &str = "01JTESTBOOT000000000000000";
const RESTORED_BOOT: &str = "01JRESTARTED000000000000";

/// A launch spec whose runtime is the given one.
pub(crate) fn spec(runtime: Runtime) -> LaunchSpec {
    LaunchSpec {
        runtime,
        target: crate::LaunchTarget {
            workload: Workload::Task(TaskId::new(TASK).unwrap()),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
        },
        image: format!("molecule-agent@sha256:{}", "a".repeat(64)),
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
        },
        env: BTreeMap::new(),
        grants: GrantsFile::new(Workload::Task(TaskId::new(TASK).unwrap()), Vec::new()),
        config_bundle: json!({"model": "marrow-author"}),
        deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
        sidecar_image: "sidecar".to_owned(),
        namespace: "seven30-tasks".to_owned(),
        restore: None,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        mounts: Vec::new(),
        workspace: crate::WorkspaceVolume::EmptyDir,
        cache_affinity: None,
    }
}

/// A molecule handle JSON for a run the fake created (or not).
pub(crate) fn handle_json(addr: SocketAddr, boot_id: &str) -> Value {
    json!({
        "runtime": MOLECULE_RUNTIME,
        "task": TASK,
        "runner": format!("http://{addr}"),
        "bootId": boot_id,
        "url": format!("http://{addr}/a2a/{TASK}/s3cr3t"),
    })
}

/// What the fake runner answers and records.
#[derive(Clone)]
pub(crate) struct FakeRunner {
    /// The runner's boot id.
    boot_id: String,
    /// Capabilities advertised in `RunInfo` (empty simulates a legacy runner).
    capabilities: Vec<String>,
    /// What `/healthz` reports as `gitRestrictions`; `None` is a runner
    /// that predates the report.
    git_restrictions: Arc<Mutex<Option<Vec<&'static str>>>>,
    /// When true, `POST /v1/runs` answers 503.
    full: bool,
    /// When set, `POST /v1/runs` answers 422 with this restore container.
    restore: Option<String>,
    /// When true, `POST /v1/runs` answers 409: no component is held.
    missing: bool,
    /// The exec answer.
    exec: ExecOutput,
    exec_delay: Duration,
    /// When true, `POST .../inputs` answers 502.
    inputs_fail: bool,
    /// When true, per-run routes answer 410: the runner holds no run.
    run_gone: bool,
    /// Bearer headers seen on `/v1/*`, in order.
    auth: Arc<Mutex<Vec<String>>>,
    /// `POST /v1/runs` bodies, in order.
    starts: Arc<Mutex<Vec<Value>>>,
    /// Deleted workloads, in order.
    deletes: Arc<Mutex<Vec<String>>>,
    /// Grants bodies PUT, in order.
    grants_puts: Arc<Mutex<Vec<Value>>>,
    /// Exec argvs, in order.
    execs: Arc<Mutex<Vec<Vec<String>>>>,
    /// Inputs bodies, in order.
    inputs: Arc<Mutex<Vec<Value>>>,
    /// Live runs: workload → its info.
    runs: Arc<Mutex<HashMap<String, RunInfo>>>,
    /// The grants file `GET .../grants` answers (the last PUT, or the
    /// launch's).
    grants: Arc<Mutex<Value>>,
}

impl Default for FakeRunner {
    fn default() -> Self {
        Self {
            boot_id: BOOT.to_owned(),
            capabilities: Vec::new(),
            git_restrictions: Arc::default(),
            full: false,
            missing: false,
            restore: None,
            exec: ExecOutput {
                code: 0,
                stdout: "{}".to_owned(),
                stderr: String::new(),
            },
            exec_delay: Duration::ZERO,
            run_gone: false,
            inputs_fail: false,
            auth: Arc::new(Mutex::new(Vec::new())),
            starts: Arc::new(Mutex::new(Vec::new())),
            deletes: Arc::new(Mutex::new(Vec::new())),
            grants_puts: Arc::new(Mutex::new(Vec::new())),
            execs: Arc::new(Mutex::new(Vec::new())),
            inputs: Arc::new(Mutex::new(Vec::new())),
            runs: Arc::new(Mutex::new(HashMap::new())),
            grants: Arc::new(Mutex::new(json!(GrantsFile::new(
                Workload::Task(TaskId::new(TASK).unwrap()),
                Vec::new()
            )))),
        }
    }
}

impl FakeRunner {
    pub(crate) async fn spawn() -> (Self, SocketAddr) {
        Self::spawn_with(|_| {}).await
    }

    async fn full() -> (Self, SocketAddr) {
        Self::spawn_with(|fake| fake.full = true).await
    }

    async fn restoring(container: &str) -> (Self, SocketAddr) {
        Self::spawn_with(|fake| fake.restore = Some(container.to_owned())).await
    }

    async fn missing_component() -> (Self, SocketAddr) {
        Self::spawn_with(|fake| fake.missing = true).await
    }

    async fn run_gone() -> (Self, SocketAddr) {
        Self::spawn_with(|fake| fake.run_gone = true).await
    }

    async fn spawn_with(configure: impl FnOnce(&mut Self)) -> (Self, SocketAddr) {
        let mut fake = Self::default();
        configure(&mut fake);
        fake.serve("127.0.0.1:0".parse().unwrap()).await
    }

    /// Makes the runner report every Git write restriction and advertise the
    /// `scoped-git-writes` capability, as a current runner does.
    pub(crate) fn modern(&mut self) {
        self.capabilities = vec![SCOPED_GIT_WRITES_CAPABILITY.to_owned()];
        *self.git_restrictions.lock().unwrap() = Some(
            daimyo_types::git_route::GitRestriction::ALL
                .map(daimyo_types::git_route::GitRestriction::as_str)
                .to_vec(),
        );
    }

    async fn serve(self, bind: SocketAddr) -> (Self, SocketAddr) {
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route("/healthz", get(healthz))
            .route("/v1/runs", post(start_run))
            .route("/v1/runs/{workload}", get(get_run).delete(delete_run))
            .route(
                "/v1/runs/{workload}/grants",
                get(read_grants).put(replace_grants),
            )
            .route("/v1/runs/{workload}/exec", post(exec))
            .route("/v1/runs/{workload}/inputs", post(inputs))
            .with_state(self.clone());
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        (self, addr)
    }

    /// A backend over a pool resolving only to this fake.
    fn backend(addr: SocketAddr) -> MoleculeBackend {
        MoleculeBackend::new(MoleculeRunners::new(
            "127.0.0.1".to_owned(),
            addr.port(),
            TOKEN.to_owned(),
        ))
    }

    /// Every run reads as the restarted runner's: the boot id changed.
    fn reboot(&self, boot_id: &str) {
        for info in self.runs.lock().unwrap().values_mut() {
            info.boot_id = boot_id.to_owned();
        }
    }

    pub(crate) fn starts(&self) -> Vec<Value> {
        self.starts.lock().unwrap().clone()
    }

    pub(crate) fn deletes(&self) -> Vec<String> {
        self.deletes.lock().unwrap().clone()
    }

    fn auths(&self) -> Vec<String> {
        self.auth.lock().unwrap().clone()
    }

    pub(crate) fn grants_puts(&self) -> Vec<Value> {
        self.grants_puts.lock().unwrap().clone()
    }

    pub(crate) fn execs(&self) -> Vec<Vec<String>> {
        self.execs.lock().unwrap().clone()
    }

    pub(crate) fn inputs(&self) -> Vec<Value> {
        self.inputs.lock().unwrap().clone()
    }

    /// The auth header is right on every call, or the call is a 401.
    fn authorized(&self, headers: &HeaderMap) -> bool {
        let value = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_owned();
        self.auth.lock().unwrap().push(value.clone());
        value == format!("Bearer {TOKEN}")
    }
}

async fn healthz(State(fake): State<FakeRunner>) -> axum::Json<Value> {
    let mut health = json!({"bootId": fake.boot_id, "agents": []});
    if let Some(reported) = fake.git_restrictions.lock().unwrap().as_ref() {
        health["gitRestrictions"] = json!(reported);
    }
    axum::Json(health)
}

async fn start_run(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if fake.missing {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"error": "no such component"})),
        )
            .into_response();
    }
    if fake.full {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({"error": "at maxRuns"})),
        )
            .into_response();
    }
    if let Some(restore) = &fake.restore {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            axum::Json(json!({"error": "restore blew up", "restore": restore})),
        )
            .into_response();
    }
    let workload = body["target"]["workload"]["id"]
        .as_str()
        .expect("a workload id")
        .to_owned();
    let grants = body["grants"].clone();
    fake.starts.lock().unwrap().push(body);
    let info = RunInfo {
        boot_id: fake.boot_id.clone(),
        path: format!("/a2a/{workload}/s3cr3t"),
        capabilities: fake.capabilities.clone(),
        runner_name: None,
    };
    *fake.grants.lock().unwrap() = grants;
    fake.runs.lock().unwrap().insert(workload, info.clone());
    (
        StatusCode::CREATED,
        axum::Json(serde_json::to_value(info).unwrap()),
    )
        .into_response()
}

async fn get_run(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    AxumPath(workload): AxumPath<String>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match fake.runs.lock().unwrap().get(&workload) {
        Some(info) => (
            StatusCode::OK,
            axum::Json(serde_json::to_value(info).unwrap()),
        )
            .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"error": "no such run"})),
        )
            .into_response(),
    }
}

async fn delete_run(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    AxumPath(workload): AxumPath<String>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    fake.runs.lock().unwrap().remove(&workload);
    fake.deletes.lock().unwrap().push(workload);
    StatusCode::NO_CONTENT.into_response()
}

async fn read_grants(State(fake): State<FakeRunner>, headers: HeaderMap) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if fake.run_gone {
        return gone();
    }
    let grants = fake.grants.lock().unwrap().clone();
    axum::Json(grants).into_response()
}

async fn replace_grants(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if fake.run_gone {
        return gone();
    }
    fake.grants_puts.lock().unwrap().push(body.clone());
    *fake.grants.lock().unwrap() = body;
    StatusCode::NO_CONTENT.into_response()
}

async fn exec(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    AxumPath(_workload): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if fake.run_gone {
        return gone();
    }
    tokio::time::sleep(fake.exec_delay).await;
    let args: Vec<String> = serde_json::from_value(body["args"].clone()).expect("args list");
    fake.execs.lock().unwrap().push(args);
    axum::Json(serde_json::to_value(&fake.exec).unwrap()).into_response()
}

async fn inputs(
    State(fake): State<FakeRunner>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !fake.authorized(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if fake.run_gone {
        return gone();
    }
    if fake.inputs_fail {
        return (
            StatusCode::BAD_GATEWAY,
            axum::Json(json!({"error": "fetch failed"})),
        )
            .into_response();
    }
    fake.inputs.lock().unwrap().push(body);
    StatusCode::NO_CONTENT.into_response()
}
/// The 410 every per-run route answers when the run is gone.
fn gone() -> Response {
    (
        StatusCode::GONE,
        axum::Json(json!({"error": "no such run"})),
    )
        .into_response()
}

/// A two-runner fleet at one port: v4 and v6 `localhost` addresses, each
/// with its own answer. The v4 runner refuses every start with 409 and
/// holds nothing; the v6 runner creates and holds runs.
async fn fleet() -> (u16, SocketAddr) {
    let (port, v4, v6) = runner_listeners().await;
    serve_runner(v4, stub_app(StubMode::Missing));
    serve_runner(v6, stub_app(StubMode::Good));
    (
        port,
        SocketAddr::new(std::net::Ipv6Addr::LOCALHOST.into(), port),
    )
}

/// The v4 and v6 `localhost` listeners of a two-runner fleet at one port. They
/// stay open from the bind on, so no other test can take the port; a port that
/// is already taken on v6 is given up for another.
async fn runner_listeners() -> (u16, tokio::net::TcpListener, tokio::net::TcpListener) {
    loop {
        let v4 = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = v4.local_addr().unwrap().port();
        match tokio::net::TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, port)).await {
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {}
            v6 => return (port, v4, v6.expect("v6 runner binds")),
        }
    }
}

/// Serves one stub runner on `listener`.
fn serve_runner(listener: tokio::net::TcpListener, app: axum::Router) {
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
}

/// What a stub runner does with a start.
#[derive(Clone, Copy, PartialEq)]
enum StubMode {
    /// Every start answers 409; nothing is held.
    Missing,
    /// Every start answers 503.
    Full,
    /// Runs are created and held.
    Good,
}

/// A runner stub.
fn stub_app(mode: StubMode) -> axum::Router {
    #[derive(Clone)]
    struct Stub {
        mode: StubMode,
    }
    async fn stub_start(State(stub): State<Stub>) -> Response {
        if stub.mode == StubMode::Missing {
            (
                StatusCode::CONFLICT,
                axum::Json(json!({"error": "no such component"})),
            )
                .into_response()
        } else if stub.mode == StubMode::Full {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({"error": "at maxRuns"})),
            )
                .into_response()
        } else {
            (
                StatusCode::CREATED,
                axum::Json(json!({"bootId": "01JPOOL", "path": format!("/a2a/{TASK}/s")})),
            )
                .into_response()
        }
    }

    async fn stub_get(State(stub): State<Stub>, AxumPath(_workload): AxumPath<String>) -> Response {
        if stub.mode == StubMode::Missing {
            (
                StatusCode::NOT_FOUND,
                axum::Json(json!({"error": "no such run"})),
            )
                .into_response()
        } else {
            (
                StatusCode::OK,
                axum::Json(json!({"bootId": "01JPOOL", "path": format!("/a2a/{TASK}/s")})),
            )
                .into_response()
        }
    }

    async fn stub_delete() -> StatusCode {
        StatusCode::NO_CONTENT
    }

    axum::Router::new()
        .route("/v1/runs", post(stub_start))
        .route("/v1/runs/{workload}", get(stub_get).delete(stub_delete))
        .with_state(Stub { mode })
}

/// A port nothing listens on (bound, then dropped).
async fn dead_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

#[tokio::test]
async fn start_returns_the_handle_and_posts_the_token() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, url) = backend
        .start(&spec(Runtime::Molecule))
        .await
        .expect("start");
    let base = format!("http://{addr}");
    assert_eq!(
        handle.0,
        json!({
            "runtime": "molecule",
            "task": TASK,
            "runner": base,
            "bootId": BOOT,
            "url": format!("{base}/a2a/{TASK}/s3cr3t"),
        })
    );
    assert_eq!(url.as_str(), format!("{base}/a2a/{TASK}/s3cr3t"));
    assert_eq!(fake.auths(), vec![format!("Bearer {TOKEN}")]);
    let posted = fake.starts();
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0]["runtime"], json!("molecule"));
}

#[tokio::test]
async fn start_is_capacity_when_every_runner_refuses() {
    let (fake, addr) = FakeRunner::full().await;
    let error = FakeRunner::backend(addr)
        .start(&spec(Runtime::Molecule))
        .await
        .expect_err("a full pool refuses");
    assert!(
        matches!(&error, LaunchError::Capacity(detail) if detail.contains("full")),
        "{error}"
    );
    // The runner was actually called and refused.
    assert_eq!(fake.auths().len(), 1);
}

#[tokio::test]
async fn start_is_capacity_when_every_runner_is_unreachable() {
    let dead = dead_port().await;
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    let error = backend
        .start(&spec(Runtime::Molecule))
        .await
        .expect_err("an unreachable pool refuses");
    assert!(matches!(error, LaunchError::Capacity(_)), "{error}");
}

#[tokio::test]
async fn start_maps_a_restore_failure_to_restore() {
    let (fake, addr) = FakeRunner::restoring("restore-journal").await;
    let error = FakeRunner::backend(addr)
        .start(&spec(Runtime::Molecule))
        .await
        .expect_err("a failed restore refuses");
    match error {
        LaunchError::Restore {
            container,
            exit_code,
            detail,
        } => {
            assert_eq!(container, "restore-journal");
            assert_eq!(exit_code, 1);
            assert!(detail.contains("restore blew up"), "{detail}");
        }
        other => panic!("{other}"),
    }
    assert_eq!(fake.auths().len(), 1);
}

#[tokio::test]
async fn locate_finds_the_run_while_its_runner_holds_it() {
    let (_fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, url) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    assert_eq!(backend.locate(&handle).await.unwrap(), Some(url));
}

#[tokio::test]
async fn locate_is_none_for_a_run_the_runner_does_not_hold() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    // The run was never started: the GET is a 404.
    let handle = Handle(handle_json(addr, BOOT));
    assert_eq!(backend.locate(&handle).await.unwrap(), None);
    // A restarted runner answers with a new boot id: gone too.
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    fake.reboot(RESTORED_BOOT);
    assert_eq!(backend.locate(&handle).await.unwrap(), None);
}

#[tokio::test]
async fn locate_finds_unready_running_runner_absent_from_pool_dns() {
    let (_fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, url) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    // A runner that dropped out of ready headless-Service DNS (e.g. draining)
    // is still live: `locate` contacts the handle's persisted runner directly
    // and confirms matching `boot_id` rather than declaring it dead.
    let dead = dead_port().await;
    let elsewhere = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    assert_eq!(elsewhere.locate(&handle).await.unwrap(), Some(url));
}

#[tokio::test]
async fn locate_errors_on_dns_failure_instead_of_claiming_dead() {
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        8090,
        TOKEN.to_owned(),
    ));
    let handle = Handle(json!({
        "runtime": MOLECULE_RUNTIME,
        "task": TASK,
        "runner": "http://nonexistent-molecule-runner.invalid.:8090",
        "bootId": BOOT,
        "url": format!("http://nonexistent-molecule-runner.invalid.:8090/a2a/{TASK}/s3cr3t"),
    }));
    let error = backend
        .locate(&handle)
        .await
        .expect_err("DNS failure is unknown (retryable), never Ok(None)");
    assert!(matches!(error, LaunchError::Molecule(_)), "{error}");
}

#[tokio::test]
async fn start_skips_a_runner_missing_the_component() {
    let (port, v6) = fleet().await;
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "localhost".to_owned(),
        port,
        TOKEN.to_owned(),
    ));
    let (handle, url) = backend
        .start(&spec(Runtime::Molecule))
        .await
        .expect("the healthy runner accepts after the 409");
    assert_eq!(handle.0["runner"], json!(format!("http://{v6}")));
    assert_eq!(handle.0["url"], json!(format!("http://{v6}/a2a/{TASK}/s")));
    assert_eq!(url.as_str(), format!("http://{v6}/a2a/{TASK}/s"));
    // The pool is idempotent across calls: finishing the run is a no-op
    // on the runner that holds it.
    backend.finish(&handle).await.unwrap();
}

#[tokio::test]
async fn start_is_start_not_capacity_when_every_runner_misses_the_component() {
    let (fake, addr) = FakeRunner::missing_component().await;
    let error = FakeRunner::backend(addr)
        .start(&spec(Runtime::Molecule))
        .await
        .expect_err("no runner holds the component");
    match &error {
        LaunchError::MissingComponent {
            component,
            detail,
            timeout,
            ..
        } => {
            assert_eq!(*timeout, Duration::ZERO);
            assert_eq!(component, &spec(Runtime::Molecule).image);
            assert!(detail.contains("no molecule runner holds"), "{detail}");
        }
        other => panic!("{other}"),
    }
    assert_eq!(fake.auths().len(), 1);
}

#[tokio::test]
async fn start_is_capacity_when_a_missing_refusal_mixes_with_a_full_runner() {
    // One runner is full, another lacks the component: capacity wins, it
    // is the signal the supervisors retry (§4.2).
    let (port, v4, v6) = runner_listeners().await;
    serve_runner(v4, stub_app(StubMode::Missing));
    serve_runner(v6, stub_app(StubMode::Full));
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "localhost".to_owned(),
        port,
        TOKEN.to_owned(),
    ));
    let error = backend
        .start(&spec(Runtime::Molecule))
        .await
        .expect_err("the fleet refuses");
    assert!(matches!(&error, LaunchError::Capacity(_)), "{error}");
}

#[tokio::test]
async fn per_run_routes_report_a_gone_run_as_a_molecule_error() {
    let (fake, addr) = FakeRunner::run_gone().await;
    let backend = FakeRunner::backend(addr);
    let handle = Handle(handle_json(addr, BOOT));
    assert_eq!(
        backend
            .exec_in_sidecar(&handle, &["snapshot".to_owned()], Duration::from_secs(5))
            .await
            .err()
            .map(|error| error.to_string()),
        Some(format!(
            "molecule runner: run {TASK} is gone from its runner"
        ))
    );
    assert_eq!(
        backend
            .replace_grants(&handle, &spec(Runtime::Molecule).grants)
            .await
            .err()
            .map(|error| error.to_string()),
        Some(format!(
            "molecule runner: run {TASK} is gone from its runner"
        ))
    );
    assert_eq!(
        backend
            .read_grants(&handle)
            .await
            .err()
            .map(|error| error.to_string()),
        Some(format!(
            "molecule runner: run {TASK} is gone from its runner"
        ))
    );
    assert_eq!(
        backend
            .fetch_inputs(&handle, &json!([]))
            .await
            .err()
            .map(|error| error.to_string()),
        Some(format!(
            "molecule runner: run {TASK} is gone from its runner"
        ))
    );
    let _ = fake;
}

#[tokio::test]
async fn locate_errors_when_a_listed_runner_does_not_answer() {
    let dead = dead_port().await;
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    let addr: SocketAddr = format!("127.0.0.1:{dead}").parse().unwrap();
    let handle = Handle(handle_json(addr, BOOT));
    let error = backend.locate(&handle).await.expect_err("unreachable");
    assert!(matches!(error, LaunchError::Molecule(_)), "{error}");
}

#[tokio::test]
async fn locate_returns_none_for_unreachable_raw_ip_absent_from_live_pool() {
    // Live pool resolves to a replacement runner on `live_addr`, while the
    // handle still points at a dead pod's old IP/port (`dead_addr`).
    let (_fake, live_addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(live_addr);
    let dead = dead_port().await;
    let dead_addr: SocketAddr = format!("127.0.0.1:{dead}").parse().unwrap();
    let handle = Handle(handle_json(dead_addr, BOOT));
    assert_eq!(backend.locate(&handle).await.unwrap(), None);
}

#[tokio::test]
async fn locate_keeps_retrying_when_pool_dns_fails_for_unreachable_raw_ip() {
    let dead = dead_port().await;
    let dead_addr: SocketAddr = format!("127.0.0.1:{dead}").parse().unwrap();
    let handle = Handle(handle_json(dead_addr, BOOT));
    let broken_pool = MoleculeBackend::new(MoleculeRunners::new(
        // The final dot keeps a resolver from appending its search domain,
        // where a wildcard record would answer.
        "nonexistent-molecule-pool.invalid.".to_owned(),
        8090,
        TOKEN.to_owned(),
    ));
    let error = broken_pool
        .locate(&handle)
        .await
        .expect_err("failed pool resolution must stay retryable");
    assert!(matches!(error, LaunchError::Molecule(_)), "{error}");
}

#[tokio::test]
async fn finish_succeeds_for_unreachable_raw_ip_absent_from_live_pool() {
    let (_fake, live_addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(live_addr);
    let dead = dead_port().await;
    let dead_addr: SocketAddr = format!("127.0.0.1:{dead}").parse().unwrap();
    backend
        .finish(&Handle(handle_json(dead_addr, BOOT)))
        .await
        .unwrap();
}

#[tokio::test]
async fn finish_is_idempotent_and_gone_runners_are_finished() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    backend.finish(&handle).await.unwrap();
    backend.finish(&handle).await.unwrap();
    assert_eq!(fake.deletes(), vec![TASK.to_owned(), TASK.to_owned()]);

    // An unready/draining runner absent from pool DNS is still contacted
    // directly so teardown reaches it.
    let dead = dead_port().await;
    let elsewhere = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    elsewhere.finish(&handle).await.unwrap();
    assert_eq!(
        fake.deletes(),
        vec![TASK.to_owned(), TASK.to_owned(), TASK.to_owned()]
    );

    // Direct TCP ConnectionRefused: no runner is listening on that socket.
    let dead_backend = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    let dead_addr: SocketAddr = format!("127.0.0.1:{dead}").parse().unwrap();
    dead_backend
        .finish(&Handle(handle_json(dead_addr, BOOT)))
        .await
        .unwrap();

    // DNS resolution failure on a hostname-based handle is unknown, never Ok.
    let dns_handle = Handle(json!({
        "runtime": MOLECULE_RUNTIME,
        "task": TASK,
        "runner": "http://nonexistent-molecule-runner.invalid.:8090",
        "bootId": BOOT,
        "url": format!("http://nonexistent-molecule-runner.invalid.:8090/a2a/{TASK}/s3cr3t"),
    }));
    let error = dead_backend
        .finish(&dns_handle)
        .await
        .expect_err("DNS failure on finish must remain retryable");
    assert!(matches!(error, LaunchError::Molecule(_)), "{error}");
}

#[tokio::test]
async fn discard_unrecorded_deletes_on_every_runner_and_skips_the_gone() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let workload = Workload::Task(TaskId::new(TASK).unwrap());
    backend
        .discard_unrecorded("seven30-tasks", &workload)
        .await
        .unwrap();
    assert_eq!(fake.deletes(), vec![TASK.to_owned()]);
    backend
        .discard_unrecorded("seven30-tasks", &workload)
        .await
        .unwrap();
    assert_eq!(fake.deletes(), vec![TASK.to_owned(), TASK.to_owned()]);

    // A pool that does not resolve to anything alive is skipped.
    let dead = dead_port().await;
    let gone = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1".to_owned(),
        dead,
        TOKEN.to_owned(),
    ));
    gone.discard_unrecorded("seven30-tasks", &workload)
        .await
        .unwrap();
}

#[tokio::test]
async fn exec_maps_a_nonzero_exit_like_the_kata_backend() {
    let (fake, addr) = FakeRunner::spawn_with(|fake| {
        fake.exec = ExecOutput {
            code: 3,
            stdout: String::new(),
            stderr: "boom".to_owned(),
        };
    })
    .await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    let error = backend
        .exec_in_sidecar(&handle, &["snapshot".to_owned()], Duration::from_secs(5))
        .await
        .expect_err("a nonzero exit fails");
    assert_eq!(error.to_string(), "backend handle: sidecar exited 3: boom");
    assert_eq!(fake.execs(), vec![vec!["snapshot".to_owned()]]);
}

#[tokio::test]
async fn exec_times_out_like_the_kata_backend() {
    let (_fake, addr) =
        FakeRunner::spawn_with(|fake| fake.exec_delay = Duration::from_secs(1)).await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    // The runner stalls longer than the caller's deadline.
    let error = backend
        .exec_in_sidecar(&handle, &["snapshot".to_owned()], Duration::ZERO)
        .await
        .expect_err("a zero timeout abandons");
    assert!(
        matches!(error, LaunchError::ExecTimeout(timeout) if timeout == Duration::ZERO),
        "{error}"
    );
}

#[tokio::test]
async fn grants_round_trip_through_the_runner() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    let read = backend.read_grants(&handle).await.unwrap();
    assert_eq!(read, spec(Runtime::Molecule).grants);

    let mut renewed = spec(Runtime::Molecule).grants;
    renewed.grants.push(daimyo_types::grants::IssuedGrant::Mcp {
        name: "web".to_owned(),
        upstream: Url::parse("http://web-mcp.example:8000/mcp").unwrap(),
        credential: None,
        tools: None,
        files: None,
    });
    backend.replace_grants(&handle, &renewed).await.unwrap();
    assert_eq!(fake.grants_puts().len(), 1);
    assert_eq!(backend.read_grants(&handle).await.unwrap(), renewed);
}

#[tokio::test]
async fn inputs_post_to_the_runner_and_a_fetch_failure_is_inputs() {
    let (fake, addr) = FakeRunner::spawn().await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    let files = json!([{"url": "http://minio/x", "path": "inputs/x.txt"}]);
    backend.fetch_inputs(&handle, &files).await.unwrap();
    assert_eq!(fake.inputs(), vec![files]);

    let (failing, addr) = FakeRunner::spawn_with(|fake| fake.inputs_fail = true).await;
    let backend = FakeRunner::backend(addr);
    let (handle, _) = backend.start(&spec(Runtime::Molecule)).await.unwrap();
    let error = backend
        .fetch_inputs(&handle, &json!([]))
        .await
        .expect_err("a failed fetch fails");
    assert!(
        matches!(&error, LaunchError::Inputs(detail) if detail.contains("fetch failed")),
        "{error}"
    );
    // A failed fetch recorded nothing delivered.
    assert!(failing.inputs().is_empty());
}

#[test]
fn rendezvous_orders_by_hash_descending_and_stably() {
    let hash = |workload: &str, addr: &SocketAddr| {
        let mut hasher = sha2::Sha256::new();
        hasher.update(workload.as_bytes());
        hasher.update(addr.to_string().as_bytes());
        hasher.finalize()
    };
    let addrs: Vec<SocketAddr> = (0..5u8)
        .map(|last| SocketAddr::new([10, 0, 0, last].into(), 8090))
        .collect();
    let mut ordered = addrs.clone();
    rendezvous_order(TASK, &mut ordered);
    let mut again = addrs.clone();
    rendezvous_order(TASK, &mut again);
    assert_eq!(ordered, again, "the order is deterministic");
    let mut sorted = ordered.clone();
    sorted.sort();
    let mut original = addrs.clone();
    original.sort();
    assert_eq!(sorted, original, "a permutation of the addresses");
    assert!(
        ordered
            .windows(2)
            .all(|pair| hash(TASK, &pair[0]) >= hash(TASK, &pair[1])),
        "descending by hash: {ordered:?}"
    );
}

#[test]
fn the_handle_round_trips_and_refuses_the_malformed() {
    let addr: SocketAddr = "127.0.0.1:8090".parse().unwrap();
    let value = handle_json(addr, BOOT);
    let handle = MoleculeHandle::from_json(&value).unwrap();
    assert_eq!(handle.task, TASK);
    assert_eq!(handle.runner, "http://127.0.0.1:8090");
    assert_eq!(handle.boot_id, BOOT);
    assert_eq!(
        handle.a2a_url().unwrap().as_str(),
        format!("http://127.0.0.1:8090/a2a/{TASK}/s3cr3t")
    );
    assert_eq!(handle.to_handle().0, value);

    // A pod handle is not a molecule handle.
    let pod = json!({"namespace": "seven30-tasks", "pod": "pod-1"});
    assert!(MoleculeHandle::from_json(&pod).is_err());
    // A handle whose runner is no URL is malformed.
    let broken = json!({
        "runtime": "molecule",
        "task": TASK,
        "runner": "not a url",
        "bootId": BOOT,
        "url": format!("http://{addr}/a2a/{TASK}/s3cr3t"),
    });
    assert!(MoleculeHandle::from_json(&broken).is_err());
}

#[test]
fn ipv6_handles_match_the_discovered_socket_address() {
    let addr: SocketAddr = "[::1]:8090".parse().unwrap();
    let handle = MoleculeHandle::from_json(&handle_json(addr, BOOT)).unwrap();
    assert_eq!(handle.socket_addr().unwrap(), addr);
    assert_eq!(
        MoleculeRunners::base_url(&addr).as_str(),
        "http://[::1]:8090/"
    );
}

#[test]
fn rendezvous_order_runners_stays_stable_across_ip_changes_when_named() {
    let mk = |name: &str, ip: [u8; 4]| {
        let addr = SocketAddr::new(ip.into(), 8090);
        ResolvedRunner {
            identity: format!("{name}:8090"),
            addr,
            runner_str: format!("http://{name}:8090"),
            base: Url::parse(&format!("http://{name}:8090")).unwrap(),
        }
    };
    let mut before = vec![
        mk(
            "daimyo-molecule-0.daimyo-molecule.daimyo-system.svc",
            [10, 244, 1, 10],
        ),
        mk(
            "daimyo-molecule-1.daimyo-molecule.daimyo-system.svc",
            [10, 244, 2, 20],
        ),
        mk(
            "daimyo-molecule-2.daimyo-molecule.daimyo-system.svc",
            [10, 244, 3, 30],
        ),
    ];
    let mut after_pod_restart = vec![
        mk(
            "daimyo-molecule-0.daimyo-molecule.daimyo-system.svc",
            [10, 244, 9, 91],
        ),
        mk(
            "daimyo-molecule-1.daimyo-molecule.daimyo-system.svc",
            [10, 244, 8, 82],
        ),
        mk(
            "daimyo-molecule-2.daimyo-molecule.daimyo-system.svc",
            [10, 244, 7, 73],
        ),
    ];
    for workload in [
        TASK,
        "01JWORKLOAD000000000000001",
        "01JWORKLOAD000000000000002",
    ] {
        rendezvous_order_runners(workload, &mut before);
        rendezvous_order_runners(workload, &mut after_pod_restart);
        let before_ids: Vec<&str> = before.iter().map(|r| r.identity.as_str()).collect();
        let after_ids: Vec<&str> = after_pod_restart
            .iter()
            .map(|r| r.identity.as_str())
            .collect();
        assert_eq!(
            before_ids, after_ids,
            "stable pod identities preserve rendezvous order across pod IP churn"
        );
    }
}

#[tokio::test]
async fn discard_unrecorded_fans_out_across_runners_in_parallel() {
    let (port, v4, v6) = runner_listeners().await;
    let (arrivals, mut requests) = tokio::sync::mpsc::unbounded_channel();
    for (runner, listener) in [("v4", v4), ("v6", v6)] {
        let arrivals = arrivals.clone();
        let delete = axum::routing::delete(move || {
            let arrivals = arrivals.clone();
            async move {
                let (release, wait) = tokio::sync::oneshot::channel();
                arrivals.send((runner, release)).unwrap();
                wait.await.unwrap();
                StatusCode::NO_CONTENT
            }
        });
        serve_runner(
            listener,
            axum::Router::new().route("/v1/runs/{workload}", delete),
        );
    }

    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "localhost".to_owned(),
        port,
        TOKEN.to_owned(),
    ));
    let workload = Workload::Task(TaskId::new(TASK).unwrap());
    // Discard tolerates transport failures. Require both requests before either
    // responds and before the client's own timeout can permit a serial call.
    let mut discard = std::pin::pin!(backend.discard_unrecorded("seven30-tasks", &workload));
    let pair = async {
        (
            requests.recv().await.unwrap(),
            requests.recv().await.unwrap(),
        )
    };
    let ((first, a), (second, b)) = tokio::select! {
        _ = &mut discard => panic!("discard returned before both deletes"),
        result = tokio::time::timeout(STATUS_TIMEOUT / 2, pair) => result.expect("both deletes in flight"),
    };
    assert_ne!(first, second);
    a.send(()).unwrap();
    b.send(()).unwrap();
    discard.await.unwrap();
}

#[tokio::test]
async fn scoped_git_capability_is_probed_fail_closed_and_gates_replace_grants() {
    let scoped = GrantsFile::new(
        Workload::Task(TaskId::new(TASK).unwrap()),
        vec![daimyo_types::grants::IssuedGrant::Git {
            name: "git-write".to_owned(),
            upstream: Url::parse("https://gitlab.example").unwrap(),
            repo: "so/daimyo".to_owned(),
            access: daimyo_types::crd::GitAccess::Write,
            token: daimyo_types::grants::SecretString::new("tok"),
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: Some(false),
        }],
    );

    // 1. Legacy runner (no capabilities): probe returns false and replace_grants refuses.
    let (legacy, legacy_addr) = FakeRunner::spawn().await;
    let legacy_backend = FakeRunner::backend(legacy_addr);
    let (legacy_handle, _) = legacy_backend
        .start(&spec(Runtime::Molecule))
        .await
        .unwrap();
    assert!(
        !legacy_backend
            .sidecar_supports_scoped_git(&legacy_handle)
            .await
            .unwrap()
    );
    let err = legacy_backend
        .replace_grants(&legacy_handle, &scoped)
        .await
        .expect_err("legacy runner must refuse scoped git write grant");
    assert!(
        matches!(err, LaunchError::Handle(ref msg) if msg.contains(SCOPED_GIT_WRITES_CAPABILITY)),
        "{err}"
    );
    assert!(legacy.grants_puts().is_empty());

    // 2. Unrelated capability still fails closed.
    let (other, other_addr) =
        FakeRunner::spawn_with(|fake| fake.capabilities = vec!["other".to_owned()]).await;
    let other_backend = FakeRunner::backend(other_addr);
    let (other_handle, _) = other_backend.start(&spec(Runtime::Molecule)).await.unwrap();
    assert!(
        !other_backend
            .sidecar_supports_scoped_git(&other_handle)
            .await
            .unwrap()
    );
    assert!(
        other_backend
            .replace_grants(&other_handle, &scoped)
            .await
            .is_err()
    );
    assert!(other.grants_puts().is_empty());

    // 3. Capable runner advertises scoped-git-writes: probe returns true and replace_grants succeeds.
    let (capable, capable_addr) = FakeRunner::spawn_with(FakeRunner::modern).await;
    let capable_backend = FakeRunner::backend(capable_addr);
    let (capable_handle, _) = capable_backend
        .start(&spec(Runtime::Molecule))
        .await
        .unwrap();
    assert!(
        capable_backend
            .sidecar_supports_scoped_git(&capable_handle)
            .await
            .unwrap()
    );
    capable_backend
        .replace_grants(&capable_handle, &scoped)
        .await
        .unwrap();
    assert_eq!(capable.grants_puts().len(), 1);
    assert_eq!(
        capable_backend.read_grants(&capable_handle).await.unwrap(),
        scoped
    );

    // 4. Restarted runner (boot id mismatch) fails closed without sending credentials.
    let stale_handle = Handle(handle_json(capable_addr, RESTORED_BOOT));
    let err = capable_backend
        .sidecar_supports_scoped_git(&stale_handle)
        .await
        .expect_err("restarted runner must report run gone");
    assert!(err.to_string().contains("is gone from its runner"), "{err}");
    let err = capable_backend
        .replace_grants(&stale_handle, &scoped)
        .await
        .expect_err("restarted runner must refuse scoped git write grant");
    assert!(err.to_string().contains("is gone from its runner"), "{err}");
    assert_eq!(capable.grants_puts().len(), 1);

    // 5. Missing run (404) fails closed without sending credentials.
    let missing_handle = Handle(json!({
        "runtime": MOLECULE_RUNTIME,
        "task": "01J9Z8GYB2M3N4P5Q6R7S8T9V1",
        "runner": format!("http://{capable_addr}"),
        "bootId": BOOT,
        "url": format!("http://{capable_addr}/a2a/01J9Z8GYB2M3N4P5Q6R7S8T9V1/s3cr3t"),
    }));
    let err = capable_backend
        .sidecar_supports_scoped_git(&missing_handle)
        .await
        .expect_err("missing run must report run gone");
    assert!(err.to_string().contains("is gone from its runner"), "{err}");
    let err = capable_backend
        .replace_grants(&missing_handle, &scoped)
        .await
        .expect_err("missing run must refuse scoped git write grant");
    assert!(err.to_string().contains("is gone from its runner"), "{err}");
    assert_eq!(capable.grants_puts().len(), 1);
}

/// The launch grants of the deployed shape: write access without push
/// options.
fn restricted_spec(task: &str) -> LaunchSpec {
    let mut spec = spec(Runtime::Molecule);
    let task = TaskId::new(task).unwrap();
    spec.target.workload = Workload::Task(task.clone());
    spec.grants = GrantsFile::new(
        Workload::Task(task),
        vec![daimyo_types::grants::IssuedGrant::Git {
            name: "repo".to_owned(),
            upstream: Url::parse("http://forge.example/").unwrap(),
            repo: "so/daimyo".to_owned(),
            access: daimyo_types::crd::GitAccess::Write,
            token: daimyo_types::grants::SecretString::new("bot-token"),
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: Some(false),
        }],
    );
    spec
}

#[tokio::test]
async fn restricted_grants_are_never_sent_to_a_runner_without_the_report() {
    let (fake, addr) = FakeRunner::spawn_with(|fake| {
        fake.capabilities = vec![SCOPED_GIT_WRITES_CAPABILITY.to_owned()];
    })
    .await;
    let backend = FakeRunner::backend(addr);
    // A runner from before the report, then one that enforces only refs.
    for reported in [None, Some(vec!["refs"])] {
        *fake.git_restrictions.lock().unwrap() = reported;
        let error = backend.start(&restricted_spec(TASK)).await.unwrap_err();
        assert!(
            matches!(&error, LaunchError::GitRestrictionsUnsupported(detail)
                if detail.ends_with("allowPushOptions")),
            "{error}"
        );
        assert!(fake.starts().is_empty());
    }

    *fake.git_restrictions.lock().unwrap() = Some(vec!["allowPushOptions", "somethingNew"]);
    let (handle, _) = backend.start(&restricted_spec(TASK)).await.unwrap();
    assert_eq!(fake.starts().len(), 1);
    backend
        .replace_grants(&handle, &restricted_spec(TASK).grants)
        .await
        .unwrap();
    assert_eq!(fake.grants_puts().len(), 1);

    *fake.git_restrictions.lock().unwrap() = None;
    let error = backend
        .replace_grants(&handle, &restricted_spec(TASK).grants)
        .await
        .unwrap_err();
    assert!(
        matches!(error, LaunchError::GitRestrictionsUnsupported(_)),
        "{error}"
    );
    assert_eq!(fake.grants_puts().len(), 1);
}

#[tokio::test]
async fn a_mixed_pool_launches_restricted_grants_only_on_the_reporting_runner() {
    let (old, v4) = FakeRunner::spawn().await;
    let mut new = FakeRunner::default();
    new.modern();
    *new.git_restrictions.lock().unwrap() = Some(vec!["allowPushOptions"]);
    let (new, _) = new
        .serve(SocketAddr::new(
            std::net::Ipv6Addr::LOCALHOST.into(),
            v4.port(),
        ))
        .await;
    let backend = MoleculeBackend::new(MoleculeRunners::new(
        "127.0.0.1,::1".to_owned(),
        v4.port(),
        TOKEN.to_owned(),
    ));
    // Several workloads, so rendezvous order puts each runner first.
    for n in 0..8 {
        let task = format!("01J9Z8GYB2M3N4P5Q6R7S8T9V{n}");
        backend.start(&restricted_spec(&task)).await.unwrap();
    }
    assert!(old.starts().is_empty());
    assert_eq!(new.starts().len(), 8);
}

/// A handle stored before runners reported their name still parses, and the
/// URL host names its runner.
#[test]
fn a_handle_without_a_runner_name_is_named_by_its_host() {
    let stored = serde_json::json!({
        "runtime": "molecule", "task": "t1", "runner": "http://10.0.0.7:8080",
        "bootId": "boot-1", "url": "http://10.0.0.7:8080/a2a/t1/secret",
    });
    let handle = crate::MoleculeHandle::from_json(&stored).expect("an old handle");
    assert_eq!(handle.runner_name, None);
    assert_eq!(handle.runner_label(), "10.0.0.7");
    assert_eq!(serde_json::to_value(&handle).expect("json"), stored);
}
