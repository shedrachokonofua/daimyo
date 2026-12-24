//! `KataPodBackend` against a `tower-test` mock of the kube API.
//!
//! `tower_test::mock::pair` starts ready for as many requests as `allow`
//! grants, and the kube client only makes progress while something answers
//! those requests, so a spawned task serves them from a script.

use std::time::Duration;

use http::{Request, Response, StatusCode};
use k8s_openapi::api::core::v1::Pod;
use kube::Client;
use kube::client::Body;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::manifest::{self, AGENT_CONTAINER, SIDECAR_CONTAINER};
use crate::{Backend, Handle, KataConfig, KataPodBackend, LaunchError};

use super::{TASK, config, spec};

/// What the scripted apiserver does with one request.
enum Step {
    /// Echo the request body back, as a create does.
    EchoCreated,
    /// Reserve an empty grants Secret and return its apiserver-assigned UID.
    ReserveGrants,
    /// Check that minted grants update the reserved Secret in place.
    WriteReservedGrants,
    /// Assert a pod is force-deleted before a capacity retry or re-mint.
    DeletePodImmediately,
    /// Check that a delete names this uid, and answer that the name has passed
    /// to another object.
    DeleteReplaced(&'static str),
    /// Respond with these bytes.
    Body(StatusCode, String),
    /// Answer every GET with this object, however often the code under test
    /// polls; the first other request moves on to the next step.
    WhileGetting(String),
}

/// A kube client whose requests are answered by `steps`, in order.
fn scripted(steps: Vec<Step>) -> Client {
    recording(steps).0
}

/// A kube client plus every request it made, answered by `steps`.
///
/// Calls past the script get a 404, so a test can see them instead of hanging.
fn recording(steps: Vec<Step>) -> (Client, mpsc::UnboundedReceiver<String>) {
    let (service, mut handle) = tower_test::mock::pair::<Request<Body>, Response<Body>>();
    handle.allow(1024);
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut steps = steps.into_iter().peekable();
        while let Some((request, send)) = handle.next_request().await {
            let _ = tx.send(format!("{} {}", request.method(), request.uri()));
            if let Some(Step::WhileGetting(body)) = steps.peek() {
                if request.method() == http::Method::GET {
                    let bytes = body.clone().into_bytes();
                    send.send_response(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(Body::from(bytes))
                            .unwrap(),
                    );
                    continue;
                }
                steps.next();
            }
            let (status, bytes) = match steps.next() {
                Some(Step::EchoCreated) => {
                    let kind = kind_of(&request);
                    let body = request.into_body().collect_bytes().await.unwrap();
                    (StatusCode::CREATED, with_type_meta(kind, &body))
                }
                Some(Step::ReserveGrants) => {
                    assert_eq!(request.method(), http::Method::POST);
                    assert_eq!(
                        request.uri().path(),
                        "/api/v1/namespaces/seven30-tasks/secrets"
                    );
                    let body = request.into_body().collect_bytes().await.unwrap();
                    let secret: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(
                        secret["metadata"]["name"],
                        format!("task-{}-grants", TASK.to_lowercase())
                    );
                    assert!(secret.get("data").is_none_or(|data| data.is_null()
                        || data.as_object().is_some_and(|data| data.is_empty())));
                    assert!(secret.get("stringData").is_none());
                    (StatusCode::CREATED, reserved_secret().into_bytes())
                }
                Some(Step::WriteReservedGrants) => {
                    assert_eq!(request.method(), http::Method::PATCH);
                    assert_eq!(
                        request.uri().path(),
                        format!(
                            "/api/v1/namespaces/seven30-tasks/secrets/task-{}-grants",
                            TASK.to_lowercase()
                        )
                    );
                    let body = request.into_body().collect_bytes().await.unwrap();
                    let patch: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(
                        patch,
                        json!({"data": manifest::grants_data(&spec().grants)})
                    );
                    let mut secret: serde_json::Value =
                        serde_json::from_str(&reserved_secret()).unwrap();
                    secret["data"] = patch["data"].clone();
                    (StatusCode::OK, serde_json::to_vec(&secret).unwrap())
                }
                Some(Step::DeletePodImmediately) => {
                    assert_eq!(request.method(), http::Method::DELETE);
                    assert!(request.uri().path().contains("/pods/"));
                    let body = request.into_body().collect_bytes().await.unwrap();
                    let params: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(params["gracePeriodSeconds"], 0);
                    (StatusCode::OK, status_body("Success", 200))
                }
                Some(Step::DeleteReplaced(uid)) => {
                    assert_eq!(request.method(), http::Method::DELETE);
                    let body = request.into_body().collect_bytes().await.unwrap();
                    let params: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(params["preconditions"]["uid"], uid);
                    (StatusCode::CONFLICT, status_body("Conflict", 409))
                }
                Some(Step::Body(status, body)) => (status, body.into_bytes()),
                Some(Step::WhileGetting(_)) => panic!("two WhileGetting steps in a row"),
                None => (StatusCode::NOT_FOUND, status_body("NotFound", 404)),
            };
            send.send_response(
                Response::builder()
                    .status(status)
                    .body(Body::from(bytes))
                    .unwrap(),
            );
        }
    });
    (Client::new(service, "default"), rx)
}

fn status(reason: &str, code: u16) -> String {
    status_body(reason, code)
        .into_iter()
        .map(char::from)
        .collect()
}

fn status_body(reason: &str, code: u16) -> Vec<u8> {
    serde_json::to_vec(&json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": reason, "code": code})).unwrap()
}

fn not_found() -> Step {
    Step::Body(StatusCode::NOT_FOUND, status("NotFound", 404))
}

fn conflict() -> Step {
    Step::Body(StatusCode::CONFLICT, status("AlreadyExists", 409))
}

/// The apiserver stamps `apiVersion` and `kind` on what it stores; the client
/// refuses a pod that comes back without them.
fn kind_of(request: &Request<Body>) -> &'static str {
    match request.uri().path().trim_end_matches('/') {
        path if path.ends_with("/secrets") => "Secret",
        path if path.ends_with("/configmaps") => "ConfigMap",
        path if path.ends_with("/persistentvolumeclaims") => "PersistentVolumeClaim",
        path if path.ends_with("/volumesnapshots") => "VolumeSnapshot",
        _ => "Pod",
    }
}

fn with_type_meta(kind: &str, body: &[u8]) -> Vec<u8> {
    let mut value: serde_json::Value = serde_json::from_slice(body).unwrap();
    let object = value.as_object_mut().unwrap();
    object.entry("apiVersion").or_insert_with(|| json!("v1"));
    object.entry("kind").or_insert_with(|| json!(kind));
    serde_json::to_vec(&value).unwrap()
}

/// The three creates a start performs, each echoed back.
fn creates() -> Vec<Step> {
    vec![Step::EchoCreated, Step::EchoCreated, Step::EchoCreated]
}

/// A created pod the apiserver has not scheduled yet.
fn pending_pod() -> Pod {
    let mut pod = manifest::task_objects(&spec(), &config()).pod;
    pod.status = Some(k8s_openapi::api::core::v1::PodStatus {
        phase: Some("Pending".to_owned()),
        ..Default::default()
    });
    pod
}

/// A pod whose sidecar is ready and whose agent is running at 10.0.0.8.
fn ready_pod() -> Pod {
    let mut pod = manifest::task_objects(&spec(), &config()).pod;
    pod.status = Some(k8s_openapi::api::core::v1::PodStatus {
        phase: Some("Running".to_owned()),
        pod_ip: Some("10.0.0.8".to_owned()),
        init_container_statuses: Some(vec![container_status(SIDECAR_CONTAINER, true)]),
        container_statuses: Some(vec![container_status(AGENT_CONTAINER, true)]),
        ..Default::default()
    });
    pod
}

fn container_status(name: &str, ready: bool) -> k8s_openapi::api::core::v1::ContainerStatus {
    k8s_openapi::api::core::v1::ContainerStatus {
        name: name.to_owned(),
        ready,
        restart_count: 0,
        image: String::new(),
        image_id: String::new(),
        container_id: None,
        state: Some(k8s_openapi::api::core::v1::ContainerState {
            running: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn paths(rx: &mut mpsc::UnboundedReceiver<String>, n: usize) -> Vec<String> {
    let mut out = Vec::new();
    for _ in 0..n {
        let path = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the backend called the api")
            .unwrap();
        out.push(path);
    }
    out
}

fn reserved_secret() -> String {
    json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": format!("task-{}-grants", TASK.to_lowercase()),
            "namespace": "seven30-tasks",
            "uid": "reserved-grants-uid",
        },
        "type": "Opaque",
    })
    .to_string()
}

#[tokio::test]
async fn prepare_grants_reserves_only_an_empty_secret_and_returns_its_uid() {
    let (client, mut seen) = recording(vec![Step::ReserveGrants]);
    let backend = KataPodBackend::new(client, config());
    let binding = backend.prepare_grants(&spec().target).await.unwrap();
    assert_eq!(binding.name, format!("task-{}-grants", TASK.to_lowercase()));
    assert_eq!(binding.uid, "reserved-grants-uid");
    let requests = paths(&mut seen, 1).await;
    assert!(requests[0].starts_with("POST /api/v1/namespaces/seven30-tasks/secrets?"));
    assert!(
        seen.try_recv().is_err(),
        "reservation must not create a ConfigMap or Pod"
    );
}

#[tokio::test]
async fn start_populates_the_reserved_secret_before_creating_config_or_pod() {
    let (client, mut seen) = recording(vec![
        Step::ReserveGrants,
        conflict(),
        Step::Body(StatusCode::OK, reserved_secret()),
        Step::WriteReservedGrants,
        Step::EchoCreated,
        Step::EchoCreated,
        Step::Body(
            StatusCode::OK,
            serde_json::to_string(&pending_pod()).unwrap(),
        ),
    ]);
    let backend = KataPodBackend::new(client, config());
    backend.prepare_grants(&spec().target).await.unwrap();
    let error = backend.start(&spec()).await.unwrap_err();
    assert!(matches!(error, LaunchError::Capacity(_)), "{error}");
    let requests = paths(&mut seen, 7).await;
    assert!(requests[1].starts_with("POST ") && requests[1].contains("/secrets?"));
    assert!(requests[2].starts_with("GET ") && requests[2].contains("/secrets/task-"));
    assert!(requests[3].starts_with("PATCH ") && requests[3].contains("/secrets/task-"));
    assert!(requests[4].starts_with("POST ") && requests[4].contains("/configmaps?"));
    assert!(requests[5].starts_with("POST ") && requests[5].contains("/pods?"));
    assert!(requests[6].starts_with("GET ") && requests[6].contains("/pods/task-"));
}

#[tokio::test]
async fn grant_binding_reads_the_existing_secret_without_mutation() {
    let (client, mut seen) = recording(vec![Step::Body(StatusCode::OK, reserved_secret())]);
    let backend = KataPodBackend::new(client, config());
    let binding = backend.grant_binding(&handle()).await.unwrap();
    assert_eq!(binding.name, format!("task-{}-grants", TASK.to_lowercase()));
    assert_eq!(binding.uid, "reserved-grants-uid");
    let requests = paths(&mut seen, 1).await;
    assert!(requests[0].starts_with("GET ") && requests[0].contains("/secrets/task-"));
    assert!(
        seen.try_recv().is_err(),
        "reading the binding must not modify the Secret"
    );
}

#[tokio::test]
async fn kubernetes_readiness_failure_preserves_the_secret_for_the_same_minted_retry() {
    let mut spec = spec();
    spec.grants
        .grants
        .push(daimyo_types::grants::IssuedGrant::Kubernetes {
            name: "cluster".to_owned(),
            upstream: url::Url::parse("https://kubernetes.example").unwrap(),
            ca_pem: "cluster-ca".to_owned(),
            token: daimyo_types::grants::SecretString::new("bound-kubernetes-token"),
        });
    let mut populated: serde_json::Value = serde_json::from_str(&reserved_secret()).unwrap();
    populated["data"] = serde_json::to_value(manifest::grants_data(&spec.grants)).unwrap();
    let mut steps = vec![Step::ReserveGrants];
    // Both attempts find the same UID and already-minted credential data.
    for _ in 0..2 {
        steps.extend([
            conflict(),
            Step::Body(StatusCode::OK, populated.to_string()),
            Step::EchoCreated,
            Step::EchoCreated,
            Step::Body(
                StatusCode::OK,
                serde_json::to_string(&pending_pod()).unwrap(),
            ),
            Step::DeletePodImmediately,
            Step::Body(StatusCode::OK, status("Success", 200)),
        ]);
    }
    let (client, mut seen) = recording(steps);
    let backend = KataPodBackend::new(client, config());
    let binding = backend.prepare_grants(&spec.target).await.unwrap();
    assert_eq!(binding.uid, "reserved-grants-uid");
    for _ in 0..2 {
        let error = backend.start(&spec).await.unwrap_err();
        assert!(matches!(error, LaunchError::Capacity(_)), "{error}");
    }
    let requests = paths(&mut seen, 15).await;
    for start in [1, 8] {
        assert!(requests[start].starts_with("POST ") && requests[start].contains("/secrets?"));
        assert!(
            requests[start + 1].starts_with("GET ")
                && requests[start + 1].contains("/secrets/task-")
        );
        assert!(
            requests[start + 2].starts_with("POST ")
                && requests[start + 2].contains("/configmaps?")
        );
        assert!(requests[start + 3].starts_with("POST ") && requests[start + 3].contains("/pods?"));
        assert!(
            requests[start + 4].starts_with("GET ") && requests[start + 4].contains("/pods/task-")
        );
        assert!(
            requests[start + 5].starts_with("DELETE ")
                && requests[start + 5].contains("/pods/task-")
        );
        assert!(
            requests[start + 6].starts_with("DELETE ")
                && requests[start + 6].contains("/configmaps/task-")
        );
    }
    assert!(
        requests
            .iter()
            .all(|request| !request.starts_with("DELETE ") || !request.contains("/secrets/"))
    );
    assert!(seen.try_recv().is_err());
}

#[tokio::test]
async fn start_creates_the_secret_the_config_map_and_the_pod_then_polls() {
    let mut steps = creates();
    // One poll comes back without a status, so the pod never looks ready and
    // the next poll finds nothing.
    steps.push(Step::Body(
        StatusCode::OK,
        serde_json::to_string(&pending_pod()).unwrap(),
    ));
    let (client, mut seen) = recording(steps);
    let backend = KataPodBackend::new(client, config())
        .with_start_timeout(std::time::Duration::from_millis(1500));
    let spec = spec();

    // The fixture's deadline is in the past, so the readiness wait ends at once
    // with the pod still unplaced: a capacity shortage, which the engine
    // retries with backoff until the task deadline and then fails `start` with
    // the rejection as its message (§8.3).
    let error = backend.start(&spec).await.unwrap_err();
    assert!(matches!(error, LaunchError::Capacity(_)), "{error}");

    let seen = paths(&mut seen, 4).await;
    assert!(
        seen[0].starts_with("POST") && seen[0].contains("/namespaces/seven30-tasks/secrets"),
        "{seen:?}"
    );
    assert!(
        seen[1].starts_with("POST") && seen[1].contains("/configmaps"),
        "{seen:?}"
    );
    assert!(
        seen[2].starts_with("POST") && seen[2].contains("/pods?"),
        "{seen:?}"
    );
    assert!(
        seen[3].starts_with("GET")
            && seen[3].contains(&format!("/pods/task-{}", TASK.to_lowercase())),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_ready_pod_is_located_by_its_ip() {
    // The probe dials the pod IP directly, so the pod reports this test's own
    // /readyz listener as its address.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
                    .await;
            });
        }
    });
    let pending = serde_json::to_string(&pending_pod()).unwrap();
    let mut pod = ready_pod();
    pod.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_owned());
    let ready = serde_json::to_string(&pod).unwrap();
    let mut steps = creates();
    // Pending, then running with an IP the probe can reach, then the locate.
    steps.push(Step::Body(StatusCode::OK, pending));
    steps.push(Step::Body(StatusCode::OK, ready.clone()));
    steps.push(Step::Body(StatusCode::OK, ready));
    let backend = KataPodBackend::new(
        scripted(steps),
        KataConfig {
            agent_port: port,
            ..KataConfig::new("sidecar")
        },
    );
    let mut spec = spec();
    // The fixture's deadline is fixed in the past; the readiness wait is
    // bounded by the task's deadline, so this task gets one an hour out.
    spec.deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);

    let (handle, url) = backend.start(&spec).await.unwrap();
    assert_eq!(url.port(), Some(port));
    assert!(url.as_str().starts_with("http://127.0.0.1:"));
    assert_eq!(
        backend.locate(&handle).await.unwrap().unwrap().port(),
        Some(port)
    );
}

/// The readiness wait ends at the task's deadline when that comes before
/// the start timeout: a task out of time is not started late (§8.5).
#[tokio::test]
async fn the_readiness_wait_ends_at_the_task_deadline() {
    let mut steps = creates();
    // The pod stays pending for the whole wait, as a real one does, however
    // often the wait polls it; the cleanup then deletes the pod, the Secret
    // and the ConfigMap.
    steps.push(Step::WhileGetting(
        serde_json::to_string(&pending_pod()).unwrap(),
    ));
    for _ in 0..3 {
        steps.push(Step::Body(StatusCode::OK, status("Success", 200)));
    }
    // The default start timeout is minutes; the deadline is a second away.
    let backend = KataPodBackend::new(scripted(steps), config());
    let mut spec = spec();
    spec.deadline = chrono::Utc::now() + chrono::TimeDelta::seconds(1);

    let error = tokio::time::timeout(std::time::Duration::from_secs(10), backend.start(&spec))
        .await
        .expect("the wait ends at the deadline, not the start timeout")
        .unwrap_err();
    assert!(matches!(error, LaunchError::Capacity(_)), "{error}");
}

/// A pod deleted while the engine waits for its readiness is gone at once:
/// the wait ends `PodVanished` within seconds, not at the start timeout (§8.7).
#[tokio::test]
async fn a_pod_deleted_while_waiting_for_readiness_is_gone_at_once() {
    let mut steps = creates();
    steps.push(Step::Body(
        StatusCode::OK,
        serde_json::to_string(&pending_pod()).unwrap(),
    ));
    // Then the pod is gone: the apiserver answers NotFound.
    steps.push(not_found());
    let backend = KataPodBackend::new(scripted(steps), config());
    let started = std::time::Instant::now();
    let mut spec = spec();
    spec.deadline = chrono::Utc::now() + chrono::TimeDelta::seconds(60);
    let error = tokio::time::timeout(Duration::from_secs(30), backend.start(&spec))
        .await
        .expect("the wait ends when the pod vanishes")
        .unwrap_err();
    assert!(matches!(error, LaunchError::PodVanished(_)), "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

/// A pod already marked for deletion while the engine waits is gone too.
#[tokio::test]
async fn a_pod_marked_for_deletion_while_waiting_is_gone_at_once() {
    let mut steps = creates();
    let mut terminating = serde_json::to_value(pending_pod()).unwrap();
    terminating["metadata"]["deletionTimestamp"] = json!("2026-10-11T00:00:00Z");
    steps.push(Step::Body(StatusCode::OK, terminating.to_string()));
    let backend = KataPodBackend::new(scripted(steps), config());
    let error = tokio::time::timeout(Duration::from_secs(30), backend.start(&spec()))
        .await
        .expect("the wait ends at once")
        .unwrap_err();
    assert!(matches!(error, LaunchError::PodVanished(_)), "{error}");
}

#[tokio::test]
async fn creates_are_idempotent_when_the_objects_already_exist() {
    let objects = manifest::task_objects(&spec(), &config());
    let steps = vec![
        conflict(),
        Step::Body(
            StatusCode::OK,
            serde_json::to_string(&objects.secret).unwrap(),
        ),
        conflict(),
        Step::Body(
            StatusCode::OK,
            serde_json::to_string(&objects.config_map).unwrap(),
        ),
        conflict(),
        Step::Body(StatusCode::OK, serde_json::to_string(&objects.pod).unwrap()),
        Step::Body(
            StatusCode::OK,
            serde_json::to_string(&pending_pod()).unwrap(),
        ),
    ];
    let (client, mut seen) = recording(steps);
    let backend = KataPodBackend::new(client, config())
        .with_start_timeout(std::time::Duration::from_millis(1500));
    let spec = spec();

    // The pod is still unplaced when the readiness wait ends: the same
    // capacity shortage (§8.3).
    let error = backend.start(&spec).await.unwrap_err();
    assert!(matches!(error, LaunchError::Capacity(_)), "{error}");
    let seen = paths(&mut seen, 7).await;
    assert_eq!(
        seen.iter().filter(|path| path.starts_with("POST")).count(),
        3,
        "{seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|path| path.starts_with("GET")).count(),
        4,
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_rejected_pod_create_removes_what_the_start_made() {
    // A ResourceQuota refuses the pod after the Secret and ConfigMap exist.
    let forbidden = serde_json::to_string(&json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "Forbidden", "code": 403,
        "message": "pods \"task-x\" is forbidden: exceeded quota: qa-tasks, requested: requests.cpu=1",
    }))
    .unwrap();
    let (client, mut seen) = recording(vec![
        Step::EchoCreated,
        Step::EchoCreated,
        Step::Body(StatusCode::FORBIDDEN, forbidden),
        Step::DeletePodImmediately,
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());

    let error = backend.start(&spec()).await.unwrap_err();
    assert!(error.to_string().contains("exceeded quota"), "{error}");
    let seen = paths(&mut seen, 6).await;
    let deletes: Vec<_> = seen
        .iter()
        .filter(|path| path.starts_with("DELETE"))
        .collect();
    assert_eq!(deletes.len(), 3, "{seen:?}");
    assert!(deletes[0].contains("/pods/"), "{seen:?}");
    assert!(deletes[1].contains("/secrets/"), "{seen:?}");
    assert!(deletes[2].contains("/configmaps/"), "{seen:?}");
}

#[tokio::test]
async fn an_unrecorded_launch_discards_deterministic_objects_before_re_mint() {
    let (client, mut seen) = recording(vec![
        Step::DeletePodImmediately,
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    let spec = spec();
    backend
        .discard_unrecorded(&spec.namespace, &spec.target.workload)
        .await
        .unwrap();
    let seen = paths(&mut seen, 3).await;
    for (path, suffix) in seen.iter().zip(["", "-grants", "-config"]) {
        assert!(path.starts_with("DELETE"), "{seen:?}");
        assert!(
            path.contains(&manifest::object_name(&spec.target.workload, suffix)),
            "{seen:?}"
        );
    }
}

/// A claim held up between its check and the delete: the names belong to a
/// newer claim's objects by then, and the apiserver refuses the old uids.
#[tokio::test]
async fn an_unrecorded_launch_is_discarded_by_uid() {
    let objects = manifest::task_objects(&spec(), &config());
    let (mut pod, mut secret, mut config_map) = (pending_pod(), objects.secret, objects.config_map);
    pod.metadata.uid = Some("old-pod".to_owned());
    secret.metadata.uid = Some("old-secret".to_owned());
    config_map.metadata.uid = Some("old-config".to_owned());
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, serde_json::to_string(&pod).unwrap()),
        Step::Body(StatusCode::OK, serde_json::to_string(&secret).unwrap()),
        Step::Body(StatusCode::OK, serde_json::to_string(&config_map).unwrap()),
        Step::DeleteReplaced("old-pod"),
        Step::DeleteReplaced("old-secret"),
        Step::DeleteReplaced("old-config"),
    ]);
    let backend = KataPodBackend::new(client, config());
    let (spec, runtime) = (spec(), crate::Runtime::Pod);
    let (namespace, workload) = (&spec.namespace, &spec.target.workload);
    let found = backend
        .find_unrecorded(runtime, namespace, workload)
        .await
        .unwrap();
    backend
        .discard_found(runtime, namespace, workload, &found)
        .await
        .expect("another object under the name is left alone");
    let seen = paths(&mut seen, 6).await;
    assert!(
        seen[3..]
            .iter()
            .all(|request| request.starts_with("DELETE")),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_capacity_timeout_force_deletes_a_pod_that_can_race_scheduling() {
    let mut pod = pending_pod();
    pod.status = Some(k8s_openapi::api::core::v1::PodStatus {
        phase: Some("Pending".to_owned()),
        ..Default::default()
    });
    let mut steps = creates();
    steps.push(Step::Body(
        StatusCode::OK,
        serde_json::to_string(&pod).unwrap(),
    ));
    steps.push(Step::DeletePodImmediately);
    steps.push(Step::Body(StatusCode::OK, status("Success", 200)));
    steps.push(Step::Body(StatusCode::OK, status("Success", 200)));
    let (client, mut seen) = recording(steps);
    let backend = KataPodBackend::new(client, config()).with_start_timeout(Duration::ZERO);
    let error = backend.start(&spec()).await.unwrap_err();
    assert!(error.is_capacity(), "{error}");
    let seen = paths(&mut seen, 7).await;
    assert!(
        seen[4].starts_with("DELETE") && seen[4].contains("/pods/"),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_missing_pod_locates_as_gone() {
    let backend = KataPodBackend::new(scripted(vec![not_found()]), config());
    let handle = handle();
    assert_eq!(backend.locate(&handle).await.unwrap(), None);
}

#[tokio::test]
async fn finish_deletes_the_pod_the_secret_and_the_config_map() {
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    backend.finish(&handle()).await.unwrap();
    let seen = paths(&mut seen, 3).await;
    assert!(
        seen[0].starts_with("DELETE") && seen[0].contains("/pods/"),
        "{seen:?}"
    );
    assert!(seen[1].contains("/secrets/"), "{seen:?}");
    assert!(seen[2].contains("/configmaps/"), "{seen:?}");
}

#[tokio::test]
async fn finish_is_idempotent_when_everything_is_already_gone() {
    let backend = KataPodBackend::new(
        scripted(vec![not_found(), not_found(), not_found()]),
        config(),
    );
    backend.finish(&handle()).await.unwrap();
    // A second finish deletes the same three objects again.
    let backend = KataPodBackend::new(
        scripted(vec![not_found(), not_found(), not_found()]),
        config(),
    );
    backend.finish(&handle()).await.unwrap();
}

/// A pod the apiserver keeps while it terminates, as a graceful DELETE (and
/// every GET until it is gone) returns it.
fn terminating_pod(grace_seconds: i64) -> String {
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": format!("task-{}", TASK.to_lowercase()),
            "namespace": "seven30-tasks",
            "uid": "old-pod-uid",
            "deletionTimestamp": "2026-10-31T13:56:39Z",
            "deletionGracePeriodSeconds": grace_seconds,
        },
    })
    .to_string()
}

/// The old pod's sidecar journals once more on SIGTERM (§8.7): `finish` must
/// not return while the apiserver still holds the terminating pod, or the
/// relaunch reuses its name and reads a manifest that is about to change.
#[tokio::test]
async fn finish_returns_only_after_a_terminating_pod_is_gone() {
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, terminating_pod(30)),
        Step::Body(StatusCode::OK, terminating_pod(30)),
        not_found(),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    backend.finish(&handle()).await.unwrap();
    let seen = paths(&mut seen, 5).await;
    assert!(
        seen[0].starts_with("DELETE") && seen[0].contains("/pods/"),
        "{seen:?}"
    );
    assert!(
        seen[1].starts_with("GET") && seen[1].contains("/pods/"),
        "{seen:?}"
    );
    assert!(
        seen[2].starts_with("GET") && seen[2].contains("/pods/"),
        "{seen:?}"
    );
    assert!(seen[3].contains("/secrets/"), "{seen:?}");
    assert!(seen[4].contains("/configmaps/"), "{seen:?}");
}

/// A pod that outlives its grace period (plus the margin) has been killed by
/// the kubelet; `finish` force-deletes the object instead of waiting forever.
#[tokio::test(start_paused = true)]
async fn finish_force_deletes_a_pod_that_outlives_its_grace() {
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, terminating_pod(1)),
        Step::WhileGetting(terminating_pod(1)),
        Step::DeletePodImmediately,
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    let started = tokio::time::Instant::now();
    backend.finish(&handle()).await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(16),
        "{:?}",
        started.elapsed()
    );
    let mut requests = Vec::new();
    while let Ok(request) = seen.try_recv() {
        requests.push(request);
    }
    let tail = &requests[requests.len() - 3..];
    assert!(
        tail[0].starts_with("DELETE") && tail[0].contains("/pods/"),
        "{requests:?}"
    );
    assert!(tail[1].contains("/secrets/"), "{requests:?}");
    assert!(tail[2].contains("/configmaps/"), "{requests:?}");
}

/// A renewal or policy refresh is a compare-and-swap on the file the sidecar
/// enforces: `read-grants` through `pods/exec` comes first, then
/// `install-grants --expected-sha256` with the credentials on stdin, and only
/// after that install is confirmed is the grants Secret patched (§9.4; the
/// tasks Role has to grant `patch`, see the test below). The credentials
/// never ride in the exec URI (apiserver audit logs record it). When the
/// read is refused nothing was installed: the error is a plain one the
/// engine treats as undelivered, and the Secret is never patched.
#[tokio::test]
async fn replacing_grants_reads_through_the_sidecar_and_never_patches_when_the_read_is_refused() {
    let (client, mut seen) = recording(vec![Step::Body(
        StatusCode::OK,
        serde_json::to_string(&json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": format!("task-{}-grants", TASK.to_lowercase())},
        }))
        .unwrap(),
    )]);
    let backend = KataPodBackend::new(client, config());
    let error = backend
        .replace_grants(&handle(), &spec().grants)
        .await
        .expect_err("the scripted apiserver refuses the exec upgrade");
    assert!(
        !matches!(error, LaunchError::GrantsDeliveryUncertain(_)),
        "a read before any install is confirmed undelivered: {error}"
    );
    assert!(!error.to_string().contains(super::GRANTS_TOKEN), "{error}");
    let first = paths(&mut seen, 1).await;
    let exec = &first[0];
    assert!(
        exec.contains("/pods/task-") && exec.contains("/exec?"),
        "{first:?}"
    );
    assert!(
        exec.contains(&format!("container={SIDECAR_CONTAINER}")),
        "{exec}"
    );
    assert!(exec.contains("command=read-grants"), "{exec}");
    assert!(
        !exec.contains(super::GRANTS_TOKEN),
        "credentials in the exec URI: {exec}"
    );
    // Nothing else was attempted: no install exec, and above all no PATCH.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut rest = Vec::new();
    while let Ok(request) = seen.try_recv() {
        rest.push(request);
    }
    assert!(rest.is_empty(), "requests after the refused read: {rest:?}");
}

/// The pod's grants are read from the sidecar, never from the Secret object,
/// which lags behind a renewal installed live.
#[tokio::test]
async fn reading_grants_execs_the_sidecar_instead_of_getting_the_secret() {
    let (client, mut seen) = recording(vec![Step::Body(StatusCode::OK, String::new())]);
    let backend = KataPodBackend::new(client, config());
    backend
        .read_grants(&handle())
        .await
        .expect_err("the scripted apiserver refuses the exec upgrade");
    let first = paths(&mut seen, 1).await;
    assert!(
        first[0].starts_with("GET")
            && first[0].contains("/pods/task-")
            && first[0].contains("/exec?")
            && first[0].contains("command=read-grants"),
        "{first:?}"
    );
    assert!(!first[0].contains("/secrets/"), "{first:?}");
}

/// The verbs the chart's tasks-namespace Role grants on Secrets.
fn chart_secret_verbs() -> Vec<String> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/helm/daimyo/templates/rbac.yaml"
    );
    let rbac = std::fs::read_to_string(path).expect("the chart's rbac.yaml");
    let mut lines = rbac.lines();
    lines
        .find(|line| line.trim() == r#"resources: ["secrets"]"#)
        .expect("a secrets rule in rbac.yaml");
    let verbs = lines
        .next()
        .and_then(|line| line.trim().strip_prefix("verbs:"))
        .expect("the verbs line of the secrets rule");
    serde_json::from_str(verbs.trim()).expect("verbs as a flow list")
}

/// Every Secret call the Kata backend makes needs a verb the tasks Role
/// grants, or the call is refused with a 403 at runtime: `create` (start),
/// `get` (`grant_binding`), `patch` (`replace_grants`, the policy refresh of
/// §9.4), `list` (the orphan reaper) and `delete` (finish). A missing
/// `patch` silently stops org tool policies reaching running tasks.
#[test]
fn the_tasks_role_grants_each_secret_verb_the_backend_uses() {
    let granted = chart_secret_verbs();
    for verb in ["create", "get", "patch", "list", "delete"] {
        assert!(
            granted.iter().any(|granted| granted == verb),
            "the tasks Role grants secrets {granted:?} but the backend needs {verb:?}"
        );
    }
}

/// Labelled pods, grants Secrets and config ConfigMaps are found by the task
/// label alone, so the sweep can reap the objects of a start that failed (or
/// a server that crashed) before any handle was recorded.
#[tokio::test]
async fn labelled_task_objects_are_listed_and_deleted_without_a_handle() {
    let spec = spec();
    let objects = manifest::task_objects(&spec, &config());
    let pvc_name = crate::workspace_pvc_name(&spec.target.workload);
    let snap_name = crate::workspace_snapshot_name(&spec.target.workload, "cold-1");
    let pvc = manifest::workspace_pvc(
        "seven30-tasks",
        &spec.target,
        &pvc_name,
        "ceph-rbd",
        "20Gi",
        None,
    );
    let snap = manifest::workspace_snapshot(
        "seven30-tasks",
        &spec.target,
        &pvc_name,
        &snap_name,
        "ceph-rbd-snapshot",
    );
    let mut failed = pending_pod();
    failed.status = Some(k8s_openapi::api::core::v1::PodStatus {
        phase: Some("Failed".to_owned()),
        ..Default::default()
    });
    let list = |api_version: &str, kind: &str, item: serde_json::Value| {
        json!({"kind": kind, "apiVersion": api_version, "metadata": {}, "items": [item]})
            .to_string()
    };
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, list("v1", "PodList", json!(failed))),
        Step::Body(
            StatusCode::OK,
            list("v1", "SecretList", json!(objects.secret)),
        ),
        Step::Body(
            StatusCode::OK,
            list("v1", "ConfigMapList", json!(objects.config_map)),
        ),
        Step::Body(
            StatusCode::OK,
            list("v1", "PersistentVolumeClaimList", json!(pvc)),
        ),
        Step::Body(
            StatusCode::OK,
            list(
                "snapshot.storage.k8s.io/v1",
                "VolumeSnapshotList",
                json!(snap),
            ),
        ),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    let found = backend.task_objects("seven30-tasks").await.unwrap();
    let name = format!("task-{}", TASK.to_lowercase());
    let object = |kind, name: String| crate::TaskObject {
        kind,
        name,
        task: TASK.to_owned(),
    };
    let expected = vec![
        object(crate::TaskObjectKind::Pod, name.clone()),
        object(crate::TaskObjectKind::Secret, format!("{name}-grants")),
        object(crate::TaskObjectKind::ConfigMap, format!("{name}-config")),
        object(
            crate::TaskObjectKind::PersistentVolumeClaim,
            pvc_name.clone(),
        ),
        object(crate::TaskObjectKind::VolumeSnapshot, snap_name.clone()),
    ];
    assert_eq!(found, expected);
    for object in &found {
        backend
            .delete_task_object("seven30-tasks", object)
            .await
            .unwrap();
    }
    let seen = paths(&mut seen, 10).await;
    for (index, kind) in ["pods", "secrets", "configmaps", "persistentvolumeclaims"]
        .into_iter()
        .enumerate()
    {
        assert!(
            seen[index].starts_with(&format!("GET /api/v1/namespaces/seven30-tasks/{kind}?"))
                && seen[index].contains("labelSelector=daimyo.shdr.ch"),
            "{seen:?}"
        );
    }
    assert!(
        seen[4].starts_with(
            "GET /apis/snapshot.storage.k8s.io/v1/namespaces/seven30-tasks/volumesnapshots?"
        ) && seen[4].contains("labelSelector=daimyo.shdr.ch"),
        "{seen:?}"
    );
    for (index, path) in [
        format!("/api/v1/namespaces/seven30-tasks/pods/{name}?"),
        format!("/api/v1/namespaces/seven30-tasks/secrets/{name}-grants?"),
        format!("/api/v1/namespaces/seven30-tasks/configmaps/{name}-config?"),
        format!("/api/v1/namespaces/seven30-tasks/persistentvolumeclaims/{pvc_name}?"),
        format!(
            "/apis/snapshot.storage.k8s.io/v1/namespaces/seven30-tasks/volumesnapshots/{snap_name}?"
        ),
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            seen[5 + index].starts_with(&format!("DELETE {path}")),
            "{seen:?}"
        );
    }
}

fn handle() -> Handle {
    Handle(json!({
        "namespace": "seven30-tasks",
        "pod": format!("task-{}", TASK.to_lowercase()),
        "secret": format!("task-{}-grants", TASK.to_lowercase()),
        "config_map": format!("task-{}-config", TASK.to_lowercase()),
        "agent_port": 8080,
        "deadline": "2026-10-06T21:15:00Z",
    }))
}

/// A role that may list pods but not Secrets (403) still has its pods
/// reaped: each kind is listed on its own (K-D16).
#[tokio::test]
async fn a_forbidden_kind_is_skipped_and_the_listable_ones_are_reaped() {
    let mut failed = pending_pod();
    failed.status = Some(k8s_openapi::api::core::v1::PodStatus {
        phase: Some("Failed".to_owned()),
        ..Default::default()
    });
    let list = |kind: &str, items: serde_json::Value| {
        json!({"kind": kind, "apiVersion": "v1", "metadata": {}, "items": items}).to_string()
    };
    let (client, mut seen) = recording(vec![
        Step::Body(StatusCode::OK, list("PodList", json!([failed]))),
        Step::Body(StatusCode::FORBIDDEN, status("Forbidden", 403)),
        Step::Body(StatusCode::OK, list("ConfigMapList", json!([]))),
        Step::Body(StatusCode::FORBIDDEN, status("Forbidden", 403)),
        Step::Body(StatusCode::NOT_FOUND, status("NotFound", 404)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    let found = backend.task_objects("seven30-tasks").await.unwrap();
    let name = format!("task-{}", TASK.to_lowercase());
    assert_eq!(
        found,
        vec![crate::TaskObject {
            kind: crate::TaskObjectKind::Pod,
            name: name.clone(),
            task: TASK.to_owned(),
        }]
    );
    backend
        .delete_task_object("seven30-tasks", &found[0])
        .await
        .unwrap();
    let seen = paths(&mut seen, 6).await;
    assert!(
        seen[5].starts_with(&format!(
            "DELETE /api/v1/namespaces/seven30-tasks/pods/{name}?"
        )),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_failed_start_whose_cleanup_fails_is_not_retried_as_capacity() {
    let quota = serde_json::to_string(&json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure",
        "reason": "Forbidden", "code": 403, "message": "exceeded quota"
    }))
    .unwrap();
    let (client, mut seen) = recording(vec![
        Step::EchoCreated,
        Step::EchoCreated,
        Step::Body(StatusCode::FORBIDDEN, quota),
        Step::Body(StatusCode::FORBIDDEN, status("Forbidden", 403)),
    ]);
    let backend = KataPodBackend::new(client, config());
    let error = backend.start(&spec()).await.unwrap_err();
    assert!(!error.is_capacity(), "{error}");
    assert!(
        error.to_string().contains("could not be cleaned up"),
        "{error}"
    );
    assert_eq!(paths(&mut seen, 4).await.len(), 4);
}

#[tokio::test]
async fn workspace_pvc_and_volume_snapshot_lifecycle_hits_expected_k8s_apis() {
    let spec = spec();
    let claim = crate::workspace_pvc_name(&spec.target.workload);
    let snap = crate::workspace_snapshot_name(&spec.target.workload, "cold-1");
    let ready_snap = json!({
        "apiVersion": "snapshot.storage.k8s.io/v1",
        "kind": "VolumeSnapshot",
        "metadata": { "name": snap, "namespace": "seven30-tasks" },
        "status": { "readyToUse": true }
    })
    .to_string();
    let (client, mut seen) = recording(vec![
        not_found(),
        Step::EchoCreated,
        Step::EchoCreated,
        Step::Body(StatusCode::OK, ready_snap),
        Step::Body(StatusCode::OK, status("Success", 200)),
        Step::Body(StatusCode::OK, status("Success", 200)),
    ]);
    let backend = KataPodBackend::new(client, config());
    backend
        .ensure_workspace_pvc(
            "seven30-tasks",
            &spec.target,
            &claim,
            "ceph-rbd",
            "20Gi",
            None,
        )
        .await
        .unwrap();
    backend
        .snapshot_workspace_pvc(
            "seven30-tasks",
            &spec.target,
            &claim,
            &snap,
            "ceph-rbd-snapshot",
            true,
        )
        .await
        .unwrap();
    backend
        .delete_workspace_pvc("seven30-tasks", &claim)
        .await
        .unwrap();
    backend
        .delete_workspace_snapshot("seven30-tasks", &snap)
        .await
        .unwrap();

    let seen = paths(&mut seen, 6).await;
    assert!(seen[0].starts_with(&format!(
        "GET /api/v1/namespaces/seven30-tasks/persistentvolumeclaims/{claim}"
    )));
    assert!(seen[1].starts_with("POST /api/v1/namespaces/seven30-tasks/persistentvolumeclaims?"));
    assert!(seen[2].starts_with(
        "POST /apis/snapshot.storage.k8s.io/v1/namespaces/seven30-tasks/volumesnapshots?"
    ));
    assert!(seen[3].starts_with(&format!(
        "GET /apis/snapshot.storage.k8s.io/v1/namespaces/seven30-tasks/volumesnapshots/{snap}"
    )));
    assert!(seen[4].starts_with(&format!(
        "DELETE /api/v1/namespaces/seven30-tasks/persistentvolumeclaims/{claim}?"
    )));
    assert!(seen[5].starts_with(&format!(
        "DELETE /apis/snapshot.storage.k8s.io/v1/namespaces/seven30-tasks/volumesnapshots/{snap}?"
    )));
}
