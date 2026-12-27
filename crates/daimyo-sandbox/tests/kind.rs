//! Kind-backed tests for the sandbox service.
//!
//! These drive a real cluster, so they sit behind the `kind-tests` feature and
//! are not part of `cargo test --workspace`:
//!
//! ```text
//! kind create cluster --name daimyo-m3
//! kubectl --context kind-daimyo-m3 apply -f - <<'EOF'
//! apiVersion: node.k8s.io/v1
//! kind: RuntimeClass
//! metadata: { name: kata }
//! handler: runc
//! EOF
//! kind load docker-image daimyo/sandbox-shell:dev --name daimyo-m3
//! DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo \
//!   cargo test -p daimyo-sandbox --features kind-tests --test kind
//! ```
//!
//! The cluster context is fixed to `kind-daimyo-m3`, and the `kata`
//! RuntimeClass is created (mapped to `runc`) when the cluster lacks it, which
//! is how kind stands in for the real thing (§20 end-to-end).

#![cfg(feature = "kind-tests")]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures::StreamExt;
use k8s_openapi::api::core::v1::{Namespace, Pod};
use k8s_openapi::api::node::v1::RuntimeClass;
use kube::Client;
use kube::api::{Api, ObjectMeta, PostParams};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use daimyo_sandbox::{
    BoxStream, CreateSandbox, ExecEvent, ExecRequest, PodRequest, SandboxConfig, SandboxError,
    SandboxService, SandboxView, StaticPolicies, pod_name, sandbox_pod,
};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, NewSandbox, OwnerKind, SandboxState};
use daimyo_types::crd::{Resources, SandboxClassSpec};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;

/// The kind cluster these tests run against.
const CLUSTER_CONTEXT: &str = "kind-daimyo-m3";
/// The org the tests create their sandboxes in.
const ORG: &str = "seven30";
/// The image loaded into the cluster before the tests run.
const IMAGE: &str = "daimyo/sandbox-shell:dev";
/// A sandbox id the tests reuse; ULID-shaped so the store accepts it.
const SANDBOX: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";

/// Permits every sandbox action for the org's principals, standing in for the
/// org `Policy` resources the baseline denies sandboxes without (§7.4).
///
/// One Cedar statement per policy, which is what a [`daimyo_sandbox::PolicySource`]
/// hands the authorizer: each pair is parsed as a single policy.
const SANDBOX_POLICIES: [(&str, &str); 2] = [
    (
        "test-sandbox-create",
        r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
    ),
    (
        "test-sandbox-use",
        r#"permit (principal, action in [Action::"sandbox::use", Action::"sandbox::delete"], resource is Sandbox);"#,
    ),
];

/// A policy source that permits every sandbox action in the org.
fn permitting() -> StaticPolicies {
    SANDBOX_POLICIES
        .iter()
        .fold(StaticPolicies::empty(), |policies, (id, text)| {
            policies.with(ORG, *id, *text)
        })
}

fn principal() -> Principal {
    Principal::User {
        org: OrgName::new(ORG).unwrap(),
        id: "shdrch".to_owned(),
        groups: vec![],
    }
}

/// The image to build sandboxes from, overridable so a job can point at a
/// differently tagged build.
fn image() -> String {
    std::env::var("DAIMYO_KIND_SANDBOX_IMAGE").unwrap_or_else(|_| IMAGE.to_owned())
}

/// A client for the kind cluster, never the ambient context.
async fn kube_client() -> Client {
    let kubeconfig = kube::config::Kubeconfig::read().expect("a kubeconfig");
    let options = kube::config::KubeConfigOptions {
        context: Some(CLUSTER_CONTEXT.to_owned()),
        ..Default::default()
    };
    let config = kube::Config::from_custom_kubeconfig(kubeconfig, &options)
        .await
        .expect("kind-daimyo-m3 in the kubeconfig");
    Client::try_from(config).expect("a client for kind-daimyo-m3")
}

/// The RuntimeClass `kata` mapped to `runc`, which is how kind stands in for
/// the real thing (§20 end-to-end).
async fn ensure_runtime_class(client: &Client) {
    let api: Api<RuntimeClass> = Api::all(client.clone());
    let class = RuntimeClass {
        metadata: ObjectMeta {
            name: Some("kata".to_owned()),
            ..ObjectMeta::default()
        },
        handler: "runc".to_owned(),
        ..RuntimeClass::default()
    };
    match api.create(&PostParams::default(), &class).await {
        Ok(_) => {}
        Err(kube::Error::Api(status)) if status.code == 409 => {}
        Err(err) => panic!("creating the kata RuntimeClass: {err}"),
    }
}

/// The `<org>-tasks` namespace the sandbox pods land in.
async fn ensure_namespace(client: &Client) {
    let api: Api<Namespace> = Api::all(client.clone());
    let namespace = Namespace {
        metadata: ObjectMeta {
            name: Some(format!("{ORG}-tasks")),
            ..ObjectMeta::default()
        },
        ..Namespace::default()
    };
    match api.create(&PostParams::default(), &namespace).await {
        Ok(_) => {}
        Err(kube::Error::Api(status)) if status.code == 409 => {}
        Err(err) => panic!("creating the tasks namespace: {err}"),
    }
}

/// A store on a fresh database with the migrations applied.
async fn store() -> Store {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    });
    let owner = daimyo_store::create_test_database(&base)
        .await
        .expect("a test database");
    Store::migrate(&owner).await.expect("migrate");
    let database = owner
        .rsplit('/')
        .next()
        .expect("a database name")
        .to_owned();
    let (scheme, rest) = base.split_once("://").expect("a url with scheme");
    let (creds, tail) = rest.split_once('@').expect("a url with credentials");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    Store::connect(
        &format!("{scheme}://daimyo_api:{password}@{hostport}/{database}"),
        &owner,
    )
    .await
    .expect("connect")
}

/// Seeds the org, its quota and the class the tests create from.
async fn seed(store: &Store) {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::orgs::upsert(&mut tx, ORG, &json!({ "quotas": {} }), 1)
        .await
        .expect("org");
    let spec = serde_json::to_value(class()).unwrap();
    sandboxes::upsert_class(&mut tx, ORG, "shell", &spec, 1, true)
        .await
        .expect("class");
    tx.commit().await.expect("commit");
}

fn class() -> SandboxClassSpec {
    SandboxClassSpec {
        egress: Vec::new(),
        image: Some(image()),
        image_repository: None,
        resources: Resources {
            cpu: "500m".to_owned(),
            memory: "512Mi".to_owned(),
            workspace: "1Gi".to_owned(),
            requests: None,
        },
        default_ttl: daimyo_types::crd::Duration::parse("1h").unwrap(),
        max_ttl: daimyo_types::crd::Duration::parse("24h").unwrap(),
        env: std::collections::BTreeMap::new(),
        nix: false,
        runtime_class_name: None,
        swarm: None,
    }
}

fn service(store: Store) -> SandboxService {
    SandboxService::with_policies(
        futures::executor::block_on(kube_client()),
        store,
        SandboxConfig {
            runtime_class: "kata".to_owned(),
            priority_class: String::new(),
            image_pull_policy: "IfNotPresent".to_owned(),
            image_pull_secrets: Vec::new(),
            warm_pools: std::collections::BTreeMap::new(),
            nix: None,
            ready_timeout: daimyo_sandbox::DEFAULT_READY_TIMEOUT,
            image_pull_timeout: daimyo_sandbox::DEFAULT_IMAGE_PULL_TIMEOUT,
            exec_image: String::new(),
        },
        Arc::new(permitting()),
    )
}

/// Prepares the cluster, the store and the service the tests share.
async fn harness() -> (Store, SandboxService) {
    let client = kube_client().await;
    ensure_runtime_class(&client).await;
    ensure_namespace(&client).await;
    let store = store().await;
    seed(&store).await;
    let service = service(store.share());
    (store, service)
}

/// Drains an event stream into the events it carried.
async fn collect(
    mut stream: BoxStream<std::result::Result<ExecEvent, SandboxError>>,
) -> Vec<ExecEvent> {
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("exec event"));
    }
    events
}

/// Drains a byte stream into one buffer.
async fn drain(mut stream: BoxStream<std::result::Result<Bytes, SandboxError>>) -> Vec<u8> {
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.expect("byte chunk"));
    }
    bytes
}

/// A byte stream over `chunks`.
fn bytes_of(chunks: Vec<Vec<u8>>) -> BoxStream<std::result::Result<Bytes, SandboxError>> {
    Box::pin(futures::stream::iter(
        chunks
            .into_iter()
            .map(|chunk| Ok(Bytes::from(chunk)))
            .collect::<Vec<_>>(),
    ))
}

/// Creates a sandbox and returns its view.
async fn create(service: &SandboxService) -> SandboxView {
    service
        .create(
            &principal(),
            CreateSandbox {
                class: "shell".to_owned(),
                image: None,
                ttl: Some(TimeDelta::minutes(10)),
                labels: json!({"purpose": "kind-test"}),
                idempotency_key: None,
            },
        )
        .await
        .expect("a sandbox")
}

#[tokio::test]
async fn exec_streams_stdout_stderr_and_the_exit_code() {
    let (_store, service) = harness().await;
    let sandbox = create(&service).await;
    assert_eq!(
        sandbox.state, "ready",
        "the pod must be running before create returns"
    );

    let events = collect(
        service
            .exec(
                &principal(),
                &sandbox.id,
                ExecRequest {
                    command: vec![
                        "sh".to_owned(),
                        "-c".to_owned(),
                        "echo out; echo err >&2; exit 3".to_owned(),
                    ],
                    cwd: None,
                    env: vec![("GREETING".to_owned(), "hello".to_owned())],
                    timeout_seconds: Some(30),
                    git_fence: None,
                },
                None,
            )
            .await
            .expect("exec"),
    )
    .await;

    let stdout: String = events
        .iter()
        .filter_map(|event| match event {
            ExecEvent::Stdout { data, .. } => Some(data.as_str()),
            _ => None,
        })
        .collect();
    let stderr: String = events
        .iter()
        .filter_map(|event| match event {
            ExecEvent::Stderr { data, .. } => Some(data.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(stdout, "out\n");
    assert_eq!(stderr, "err\n");
    assert_eq!(
        events.last(),
        Some(&ExecEvent::Exit {
            exit_code: Some(3),
            timed_out: false
        })
    );

    service
        .delete(&principal(), &sandbox.id)
        .await
        .expect("delete");
}

#[tokio::test]
async fn files_round_trip_through_the_workspace() {
    let (_store, service) = harness().await;
    let sandbox = create(&service).await;

    service
        .write_file(
            &principal(),
            &sandbox.id,
            "notes/hello.txt",
            bytes_of(vec![b"hello sandbox\n".to_vec()]),
        )
        .await
        .expect("write");

    let read = drain(
        service
            .read_file(&principal(), &sandbox.id, "notes/hello.txt")
            .await
            .expect("read"),
    )
    .await;
    assert_eq!(read, b"hello sandbox\n");

    // A path that escapes the workspace is rejected before the guest sees it.
    assert!(
        service
            .read_file(&principal(), &sandbox.id, "../etc/passwd")
            .await
            .is_err(),
        "an escaping path must be rejected"
    );

    service
        .delete(&principal(), &sandbox.id)
        .await
        .expect("delete");
}

#[tokio::test]
async fn archives_round_trip_as_tar_streams() {
    let (_store, service) = harness().await;
    let sandbox = create(&service).await;

    // A tar of one file, built in the test process.
    let mut archive = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut archive);
        let mut header = tar::Header::new_gnu();
        header.set_size(6);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, "incoming.txt", &b"tarred"[..])
            .expect("append");
        builder.finish().expect("finish");
    }
    service
        .put_archive(
            &principal(),
            &sandbox.id,
            Some("incoming"),
            bytes_of(vec![archive]),
        )
        .await
        .expect("put archive");

    let downloaded = drain(
        service
            .get_archive(&principal(), &sandbox.id, Some("incoming"))
            .await
            .expect("get archive"),
    )
    .await;
    let mut unpacked = tar::Archive::new(std::io::Cursor::new(downloaded));
    let mut found = BTreeMap::new();
    for entry in unpacked.entries().expect("entries") {
        let mut entry = entry.expect("entry");
        let path = entry
            .path()
            .expect("path")
            .to_string_lossy()
            .trim_start_matches("./")
            .to_owned();
        let mut contents = Vec::new();
        std::io::Read::read_to_end(&mut entry, &mut contents).expect("read entry");
        found.insert(path, contents);
    }
    assert_eq!(
        found.get("incoming.txt").map(Vec::as_slice),
        Some(&b"tarred"[..])
    );

    service
        .delete(&principal(), &sandbox.id)
        .await
        .expect("delete");
}

#[tokio::test]
async fn the_reaper_deletes_an_expired_sandbox() {
    let (store, service) = harness().await;
    let client = kube_client().await;

    // A sandbox whose TTL has already passed, with a pod to delete.
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &NewSandbox {
            id: SANDBOX.to_owned(),
            org: OrgName::new(ORG).unwrap(),
            class: "shell".to_owned(),
            owner_kind: OwnerKind::Principal,
            owner: "user:shdrch".to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() - TimeDelta::minutes(5),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(SANDBOX),
        },
    )
    .await
    .expect("insert");
    sandboxes::transition(
        &mut tx,
        SANDBOX,
        SandboxState::Creating,
        SandboxState::Ready,
        Some(&pod_name(SANDBOX)),
    )
    .await
    .expect("transition");
    tx.commit().await.expect("commit");

    // The pod itself, so the reaper has something to delete.
    let pods: Api<Pod> = Api::namespaced(client.clone(), &format!("{ORG}-tasks"));
    let spec = class();
    pods.create(
        &PostParams::default(),
        &sandbox_pod(
            &PodRequest {
                org: &OrgName::new(ORG).unwrap(),
                id: SANDBOX,
                class: "shell",
                image: spec.image.as_deref().unwrap(),
                resources: &spec.resources,
                ttl_seconds: 60,
                owner_task: None,
                env: &spec.env,
                nix: false,
                runtime_class: None,
                remote_browser: false,
                swarm_pod: None,
            },
            &SandboxConfig::default(),
        ),
    )
    .await
    .expect("pod");

    assert_eq!(service.reap_expired().await.expect("reap"), 1);
    let mut tx = store.engine_tx().await.expect("tx");
    let row = sandboxes::get(&mut tx, SANDBOX)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, SandboxState::Deleted);
    drop(tx);
    // Deletion is asynchronous: the pod disappears once the kubelet confirms.
    let mut gone = false;
    for _ in 0..60 {
        if pods.get(&pod_name(SANDBOX)).await.is_err() {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    assert!(gone, "the reaper must delete the pod");
}

#[tokio::test]
async fn the_reaper_loop_stops_on_shutdown() {
    let (_store, service) = harness().await;
    let service = Arc::new(service);
    let shutdown = CancellationToken::new();
    let handle = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { service.task_reaper(shutdown).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    shutdown.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("the reaper stops on shutdown")
        .expect("the reaper task");
}
