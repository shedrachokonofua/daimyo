//! Unit tests for the sandbox service: the pod manifest, the wire shapes and
//! the problem mapping. Tests that need PostgreSQL live in `tests/`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::TimeDelta;
use serde_json::{Value, json};

use daimyo_types::crd::{Resources, SandboxClassSpec};
use daimyo_types::ids::OrgName;

use crate::error::SandboxError;
use crate::manifest::{
    self, CONTAINER, LABEL_ORG, LABEL_OWNER_TASK, LABEL_SANDBOX, LABEL_SANDBOX_CLASS, PodRequest,
};
use crate::service::{ExecEvent, ExecRequest, SandboxConfig, SandboxView};

const IMAGE: &str = "registry.example/daimyo/shell@sha256:abc123";
const SANDBOX: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
const CLASS: &str = "shell";
const TASK: &str = "01JAAAAAAAAAAAAAAAAAAAAAAA";

fn class() -> SandboxClassSpec {
    SandboxClassSpec {
        egress: Vec::new(),
        image: Some(IMAGE.to_owned()),
        image_repository: None,
        resources: Resources {
            cpu: "500m".to_owned(),
            memory: "1Gi".to_owned(),
            workspace: "4Gi".to_owned(),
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

/// Renders the pod a task-owned sandbox gets, with the §10.1 defaults.
fn task_pod() -> Value {
    let class = class();
    serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 3600,
            owner_task: Some(TASK),
            env: &class.env,
            nix: false,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig::default(),
    ))
    .unwrap()
}

/// Renders the pod a principal-owned sandbox gets, with a custom runtime class.
fn principal_pod() -> Value {
    let class = class();
    serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 1800,
            owner_task: None,
            env: &class.env,
            nix: false,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig {
            runtime_class: "runc".to_owned(),
            priority_class: String::new(),
            image_pull_policy: "Always".to_owned(),
            image_pull_secrets: vec!["gitlab-registry".to_owned()],
            warm_pools: std::collections::BTreeMap::new(),
            nix: None,
            ready_timeout: crate::DEFAULT_READY_TIMEOUT,
            image_pull_timeout: crate::DEFAULT_IMAGE_PULL_TIMEOUT,
            exec_image: String::new(),
        },
    ))
    .unwrap()
}

#[test]
fn the_task_pod_matches_the_spec() {
    insta::assert_yaml_snapshot!("task-pod", task_pod());
}

#[test]
fn the_principal_pod_uses_the_configured_runtime_class() {
    insta::assert_yaml_snapshot!("principal-pod", principal_pod());
}

#[test]
fn the_pod_carries_the_spec_invariants() {
    let pod = task_pod();
    let spec = &pod["spec"];
    assert_eq!(spec["runtimeClassName"], "kata");
    assert_eq!(spec["restartPolicy"], "Never");
    assert!(spec.get("priorityClassName").is_none());
    assert_eq!(spec["automountServiceAccountToken"], false);
    // TTL seconds, exactly.
    assert_eq!(spec["activeDeadlineSeconds"], 3600);
    // No service account, so no token is mounted.
    assert_eq!(spec["serviceAccountName"], "");
    assert_eq!(spec["volumes"].as_array().unwrap().len(), 1);

    let container = &spec["containers"][0];
    assert_eq!(container["name"], CONTAINER);
    assert_eq!(container["image"], IMAGE);
    assert_eq!(container["command"], json!(["sleep", "infinity"]));
    assert_eq!(container["volumeMounts"][0]["mountPath"], "/workspace");
    assert!(container["env"].is_null(), "a sandbox has no environment");
    assert!(!pod.to_string().contains("secretKeyRef"));
    assert!(!pod.to_string().contains("valueFrom"));
}

#[test]
fn class_env_lands_on_the_sandbox_container_without_secret_refs() {
    let mut class = class();
    class.env.insert(
        "HTTPS_PROXY".to_owned(),
        "http://egress.internal:3128".to_owned(),
    );
    class.env.insert(
        "HTTP_PROXY".to_owned(),
        "http://egress.internal:3128".to_owned(),
    );
    class
        .env
        .insert("NO_PROXY".to_owned(), "localhost,127.0.0.1".to_owned());
    let pod = serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 3600,
            owner_task: None,
            env: &class.env,
            nix: false,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig::default(),
    ))
    .unwrap();
    let container = &pod["spec"]["containers"][0];
    assert_eq!(
        container["env"],
        json!([
            {"name": "HTTPS_PROXY", "value": "http://egress.internal:3128"},
            {"name": "HTTP_PROXY", "value": "http://egress.internal:3128"},
            {"name": "NO_PROXY", "value": "localhost,127.0.0.1"}
        ])
    );
    assert!(!pod.to_string().contains("secretKeyRef"));
    assert!(!pod.to_string().contains("valueFrom"));
}

#[test]
fn pull_secrets_land_on_the_pod() {
    assert_eq!(
        principal_pod()["spec"]["imagePullSecrets"],
        json!([{ "name": "gitlab-registry" }]),
        "configured pull secrets land on the pod"
    );
    assert!(
        task_pod()["spec"].get("imagePullSecrets").is_none(),
        "no pull secrets by default"
    );
}

#[test]
fn the_labels_identify_the_org_sandbox_and_owning_task() {
    let labels = task_pod()["metadata"]["labels"].clone();
    assert_eq!(labels["daimyo.shdr.ch/org"], "seven30");
    assert_eq!(labels["daimyo.shdr.ch/sandbox"], SANDBOX);
    assert_eq!(labels["daimyo.shdr.ch/sandbox-class"], CLASS);
    assert_eq!(labels["daimyo.shdr.ch/owner-task"], TASK);
    assert!(
        principal_pod()["metadata"]["labels"]
            .get("daimyo.shdr.ch/owner-task")
            .is_none(),
        "a principal-owned sandbox carries no owner-task label"
    );
    for pod in [task_pod(), principal_pod()] {
        assert!(
            pod["metadata"]["labels"]
                .get("daimyo.shdr.ch/swarm-sandbox")
                .is_none(),
            "only a swarm sandbox pod may reach the git port"
        );
    }
    let _ = (
        LABEL_ORG,
        LABEL_SANDBOX,
        LABEL_SANDBOX_CLASS,
        LABEL_OWNER_TASK,
    );
}

#[test]
fn a_zero_ttl_still_produces_a_live_pod() {
    let class = class();
    let pod = manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 0,
            owner_task: None,
            env: &class.env,
            nix: false,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig::default(),
    );
    // Kubernetes rejects a pod with no deadline at all.
    assert_eq!(
        pod.spec.unwrap().active_deadline_seconds,
        Some(1),
        "a zero TTL must still be a live pod"
    );
}

#[test]
fn exec_events_serialize_as_the_sse_shapes() {
    let text: Value = serde_json::to_value(&ExecEvent::Stdout {
        data: "hello\n".to_owned(),
        encoding: None,
    })
    .unwrap();
    assert_eq!(text, json!({"type": "stdout", "data": "hello\n"}));

    let binary: Value = serde_json::to_value(&ExecEvent::Stderr {
        data: "//4=".to_owned(),
        encoding: Some("base64".to_owned()),
    })
    .unwrap();
    assert_eq!(
        binary,
        json!({"type": "stderr", "data": "//4=", "encoding": "base64"})
    );

    let exit: Value = serde_json::to_value(&ExecEvent::Exit {
        exit_code: Some(2),
        timed_out: false,
    })
    .unwrap();
    assert_eq!(
        exit,
        json!({"type": "exit", "exitCode": 2, "timedOut": false})
    );

    let killed: Value = serde_json::to_value(&ExecEvent::Exit {
        exit_code: None,
        timed_out: true,
    })
    .unwrap();
    assert_eq!(
        killed,
        json!({"type": "exit", "exitCode": null, "timedOut": true})
    );
}

#[test]
fn an_exec_request_round_trips_through_json() {
    let request = ExecRequest {
        command: vec!["bash".to_owned(), "-lc".to_owned(), "ls".to_owned()],
        cwd: Some("dir".to_owned()),
        env: vec![("A".to_owned(), "1".to_owned())],
        timeout_seconds: Some(30),
        git_fence: None,
    };
    let json = serde_json::to_value(&request).unwrap();
    assert_eq!(json["command"][0], "bash");
    assert_eq!(json["timeoutSeconds"], 30);
    let back: ExecRequest = serde_json::from_value(json).unwrap();
    assert_eq!(back, request);
}

#[test]
fn a_view_round_trips_through_json() {
    let view = SandboxView {
        id: SANDBOX.to_owned(),
        state: "ready".to_owned(),
        class: "shell".to_owned(),
        image: IMAGE.to_owned(),
        owner: "user:shdrch".to_owned(),
        expires_at: "2026-10-08T12:00:00Z".parse().unwrap(),
        labels: json!({"purpose": "repro"}),
        message: None,
    };
    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(json["state"], "ready");
    assert_eq!(json["image"], IMAGE);
    assert_eq!(json["expiresAt"], "2026-10-08T12:00:00Z");
    let back: SandboxView = serde_json::from_value(json).unwrap();
    assert_eq!(back, view);
}

#[test]
fn problems_carry_the_status_and_extra_fields_of_the_spec() {
    let denied = SandboxError::Denied {
        policies: vec!["baseline-task-sandbox-owner".to_owned()],
    };
    let problem = denied.problem();
    assert_eq!(problem.status(), 403);
    assert_eq!(
        problem.extra["policies"],
        json!(["baseline-task-sandbox-owner"])
    );

    let quota = SandboxError::Quota { retry_after: 30 };
    let problem = quota.problem();
    assert_eq!(problem.status(), 429);
    assert_eq!(problem.extra["limit"], "sandboxes");
    assert_eq!(problem.extra["retry_after"], 30);

    let invalid = SandboxError::Invalid {
        detail: "path must not contain '..'".to_owned(),
    };
    let problem = invalid.problem();
    assert_eq!(problem.status(), 422);
    assert_eq!(
        problem.type_uri(),
        "https://daimyo.home.shdr.ch/errors/invalid-input"
    );

    let conflict = SandboxError::Conflict {
        id: SANDBOX.to_owned(),
        state: "creating".to_owned(),
        message: None,
    };
    assert_eq!(conflict.problem().status(), 409);
}

#[test]
fn an_image_not_allowed_problem_is_400_image_not_allowed() {
    let problem = SandboxError::ImageNotAllowed {
        detail: "image \"x\" is not allowed".to_owned(),
    }
    .problem();
    assert_eq!(problem.status(), 400);
    assert_eq!(
        problem.type_uri(),
        "https://daimyo.home.shdr.ch/errors/image-not-allowed"
    );
}

#[test]
fn an_unavailable_problem_names_its_cause_but_not_the_store() {
    let api = SandboxError::Kube(kube::Error::Api(
        kube::core::Status::failure("container sandbox is not valid", "BadRequest")
            .with_code(400)
            .boxed(),
    ));
    let problem = api.problem();
    assert_eq!(problem.status(), 503);
    assert_eq!(
        problem.detail.as_deref(),
        Some("kubernetes api returned 400 BadRequest: container sandbox is not valid")
    );
    assert_eq!(problem.extra["retry_after"], 30);

    let upgrade = SandboxError::Kube(kube::Error::UpgradeConnection(
        kube::client::UpgradeConnectionError::ProtocolSwitch(http_status(403)),
    ));
    assert_eq!(
        upgrade.problem().detail.as_deref(),
        Some("exec upgrade failed: failed to switch protocol: 403 Forbidden")
    );

    let exec = SandboxError::Exec("command exited with status 1: tee: denied".to_owned());
    assert_eq!(
        exec.problem().detail.as_deref(),
        Some("command exited with status 1: tee: denied")
    );

    let long = SandboxError::Exec("x".repeat(2_000));
    let detail = long.problem().detail.unwrap_or_default();
    assert_eq!(detail.chars().count(), 513);
    assert!(detail.ends_with('…'));
}

#[test]
fn the_logged_chain_keeps_every_layer_once() {
    let err = SandboxError::Kube(kube::Error::UpgradeConnection(
        kube::client::UpgradeConnectionError::ProtocolSwitch(http_status(500)),
    ));
    assert_eq!(
        crate::error::chain(&err),
        "kubernetes api: failed to upgrade to a WebSocket connection: \
         failed to switch protocol: 500 Internal Server Error"
    );
}

fn http_status(code: u16) -> http::StatusCode {
    http::StatusCode::from_u16(code).expect("a valid status code")
}

#[test]
fn the_ttl_is_clamped_to_the_class_bounds() {
    let class = class();
    let principal = daimyo_types::principal::Principal::User {
        org: OrgName::new("seven30").unwrap(),
        id: "shdrch".to_owned(),
        groups: vec![],
    };
    let ttl = crate::clamp_ttl(None, &class, &principal, chrono::Utc::now(), None).unwrap();
    assert_eq!(ttl, TimeDelta::hours(1));
    let ttl = crate::clamp_ttl(
        Some(TimeDelta::hours(100)),
        &class,
        &principal,
        chrono::Utc::now(),
        None,
    )
    .unwrap();
    assert_eq!(ttl, TimeDelta::hours(24));
}

#[tokio::test]
async fn warm_pool_matching_prefers_exact_org_class_then_wildcard_and_falls_back_on_custom_image() {
    use std::collections::BTreeMap;

    use crate::{
        AgentSandboxBackend, SandboxLaunchRequest, WarmPoolSpec, resolve_warm_pool,
        sandbox_claim_manifest,
    };

    let personal = OrgName::new("personal").unwrap();
    let seven30 = OrgName::new("seven30").unwrap();
    let warm_pools = BTreeMap::from([
        (
            "personal/dev".to_owned(),
            WarmPoolSpec {
                template: "dev-sandbox".to_owned(),
                warmpool: Some("dev-sandbox".to_owned()),
            },
        ),
        (
            "*/dev".to_owned(),
            WarmPoolSpec {
                template: "shared-dev".to_owned(),
                warmpool: None,
            },
        ),
    ]);

    // Exact `<org>/<class>` wins over `*/<class>`.
    assert_eq!(
        resolve_warm_pool(&warm_pools, &personal, "dev"),
        Some(&WarmPoolSpec {
            template: "dev-sandbox".to_owned(),
            warmpool: Some("dev-sandbox".to_owned()),
        })
    );
    // Wildcard `*/<class>` matches other orgs.
    assert_eq!(
        resolve_warm_pool(&warm_pools, &seven30, "dev"),
        Some(&WarmPoolSpec {
            template: "shared-dev".to_owned(),
            warmpool: None,
        })
    );
    // Unmapped class returns None.
    assert_eq!(resolve_warm_pool(&warm_pools, &personal, "ci"), None);

    let kube =
        kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap())).unwrap();
    let backend = AgentSandboxBackend::new(
        kube,
        SandboxConfig {
            warm_pools: warm_pools.clone(),
            ..SandboxConfig::default()
        },
    );
    let class = class();
    let expires_at: chrono::DateTime<chrono::Utc> = "2026-12-08T18:00:00Z".parse().unwrap();

    // Fixed-image mapped class matches warm pool.
    let fixed_req = SandboxLaunchRequest {
        org: &personal,
        id: SANDBOX,
        class: "dev",
        image: IMAGE,
        custom_image: false,
        resources: &class.resources,
        ttl_seconds: 3600,
        expires_at,
        owner_task: Some(TASK),
        env: &class.env,
        nix: false,
        runtime_class: None,
        remote_browser: false,
        swarm_pod: None,
    };
    let pool = backend
        .match_warm_pool(&fixed_req)
        .expect("mapped fixed-image class matches warm pool");

    // Verify rendered SandboxClaim manifest structure.
    let claim = serde_json::to_value(sandbox_claim_manifest(&fixed_req, pool)).unwrap();
    assert_eq!(claim["apiVersion"], "extensions.agents.x-k8s.io/v1alpha1");
    assert_eq!(claim["kind"], "SandboxClaim");
    assert_eq!(claim["metadata"]["name"], manifest::pod_name(SANDBOX));
    assert_eq!(claim["metadata"]["namespace"], "personal-tasks");
    assert_eq!(claim["metadata"]["labels"][LABEL_ORG], "personal");
    assert_eq!(claim["metadata"]["labels"][LABEL_SANDBOX], SANDBOX);
    assert_eq!(claim["metadata"]["labels"][LABEL_SANDBOX_CLASS], "dev");
    assert_eq!(claim["metadata"]["labels"][LABEL_OWNER_TASK], TASK);
    assert_eq!(claim["spec"]["sandboxTemplateRef"]["name"], "dev-sandbox");
    assert_eq!(claim["spec"]["warmpool"], "dev-sandbox");
    assert_eq!(
        claim["spec"]["additionalPodMetadata"]["labels"][LABEL_SANDBOX],
        SANDBOX
    );
    assert_eq!(
        claim["spec"]["additionalPodMetadata"]["labels"][LABEL_SANDBOX_CLASS],
        "dev"
    );
    assert_eq!(
        claim["spec"]["additionalPodMetadata"]["labels"][LABEL_ORG],
        "personal"
    );
    assert_eq!(
        claim["spec"]["additionalPodMetadata"]["labels"][LABEL_OWNER_TASK],
        TASK
    );
    assert_eq!(claim["spec"]["lifecycle"]["shutdownPolicy"], "Delete");
    assert_eq!(
        claim["spec"]["lifecycle"]["shutdownTime"],
        "2026-12-08T18:00:00Z"
    );

    // Custom `req.image` (`imageRepository` class) forces direct-Pod fallback.
    let custom_req = SandboxLaunchRequest {
        custom_image: true,
        ..fixed_req
    };
    assert!(
        backend.match_warm_pool(&custom_req).is_none(),
        "custom req.image must bypass warm pool and fall back to direct Pod"
    );

    // Unmapped class forces direct-Pod fallback.
    let unmapped_req = SandboxLaunchRequest {
        class: "other",
        ..fixed_req
    };
    assert!(backend.match_warm_pool(&unmapped_req).is_none());

    // Without `warmpool` field, `spec.warmpool` is omitted cleanly.
    let wildcard_pool = resolve_warm_pool(&warm_pools, &seven30, "dev").unwrap();
    let wildcard_claim =
        serde_json::to_value(sandbox_claim_manifest(&fixed_req, wildcard_pool)).unwrap();
    assert!(wildcard_claim["spec"].get("warmpool").is_none());
}

#[tokio::test]
async fn agent_sandbox_backend_claims_warmpool_pod_and_falls_back_for_custom_images() {
    use std::collections::BTreeMap;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::{AgentSandboxBackend, SandboxBackend, SandboxLaunchRequest, WarmPoolSpec};

    let server = MockServer::start().await;
    let org = OrgName::new("personal").unwrap();
    let class = class();
    let expires_at: chrono::DateTime<chrono::Utc> = "2026-12-08T18:00:00Z".parse().unwrap();
    let claim_name = manifest::pod_name(SANDBOX);
    let claimed_pod_name = "dev-sandbox-warmpool-abcde";

    // 1. Mapped fixed-image class creates SandboxClaim and resolves warm-pool Pod name.
    Mock::given(method("POST"))
        .and(path(
            "/apis/extensions.agents.x-k8s.io/v1alpha1/namespaces/personal-tasks/sandboxclaims",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1alpha1",
            "kind": "SandboxClaim",
            "metadata": { "name": claim_name, "namespace": "personal-tasks" },
            "spec": { "sandboxTemplateRef": { "name": "dev-sandbox" } },
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!(
            "/apis/extensions.agents.x-k8s.io/v1alpha1/namespaces/personal-tasks/sandboxclaims/{claim_name}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1alpha1",
            "kind": "SandboxClaim",
            "metadata": { "name": claim_name, "namespace": "personal-tasks" },
            "spec": { "sandboxTemplateRef": { "name": "dev-sandbox" } },
            "status": { "sandbox": { "name": claim_name } },
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/v1/namespaces/personal-tasks/pods"))
        .and(query_param(
            "labelSelector",
            format!("{LABEL_SANDBOX}={SANDBOX}"),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "PodList",
            "metadata": {},
            "items": [{
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": claimed_pod_name,
                    "namespace": "personal-tasks",
                    "labels": {
                        "daimyo.shdr.ch/org": "personal",
                        "daimyo.shdr.ch/sandbox": SANDBOX,
                    },
                },
                "status": { "phase": "Running" },
            }],
        })))
        .mount(&server)
        .await;

    // 2. Delete tears down SandboxClaim + Pod cleanly.
    Mock::given(method("DELETE"))
        .and(path(format!(
            "/apis/extensions.agents.x-k8s.io/v1alpha1/namespaces/personal-tasks/sandboxclaims/{claim_name}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Success",
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!(
            "/api/v1/namespaces/personal-tasks/pods/{claimed_pod_name}"
        )))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Failure",
            "reason": "NotFound",
            "code": 404,
        })))
        .expect(1)
        .mount(&server)
        .await;

    // 3. Fallback path (custom_image = true) creates a direct Pod instead of a SandboxClaim.
    let fallback_id = "01JBBBBBBBBBBBBBBBBBBBBBBB";
    let fallback_pod = manifest::pod_name(fallback_id);
    Mock::given(method("POST"))
        .and(path("/api/v1/namespaces/personal-tasks/pods"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": fallback_pod, "namespace": "personal-tasks" },
            "status": { "phase": "Running" },
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!(
            "/api/v1/namespaces/personal-tasks/pods/{fallback_pod}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": fallback_pod, "namespace": "personal-tasks" },
            "status": { "phase": "Running" },
        })))
        .mount(&server)
        .await;

    let kube = kube::Client::try_from(kube::Config::new(server.uri().parse().unwrap())).unwrap();
    let backend = AgentSandboxBackend::new(
        kube,
        SandboxConfig {
            warm_pools: BTreeMap::from([(
                "personal/dev".to_owned(),
                WarmPoolSpec {
                    template: "dev-sandbox".to_owned(),
                    warmpool: Some("dev-sandbox".to_owned()),
                },
            )]),
            ..SandboxConfig::default()
        },
    )
    .with_timings(Duration::from_secs(5), Duration::from_millis(10));

    let warm_req = SandboxLaunchRequest {
        org: &org,
        id: SANDBOX,
        class: "dev",
        image: IMAGE,
        custom_image: false,
        resources: &class.resources,
        ttl_seconds: 3600,
        expires_at,
        owner_task: None,
        env: &class.env,
        nix: false,
        runtime_class: None,
        remote_browser: false,
        swarm_pod: None,
    };
    let resolved = backend.launch(&warm_req).await.unwrap();
    assert_eq!(resolved, claimed_pod_name);
    backend
        .delete(&org, SANDBOX, Some(&resolved))
        .await
        .unwrap();

    let custom_req = SandboxLaunchRequest {
        id: fallback_id,
        custom_image: true,
        ..warm_req
    };
    let fallback_resolved = backend.launch(&custom_req).await.unwrap();
    assert_eq!(fallback_resolved, fallback_pod);
}

/// The server's Nix runtime, as `[nix]` configures it.
fn nix_config() -> daimyo_types::nix::NixConfig {
    daimyo_types::nix::NixConfig {
        image: "registry.example/daimyo-nix@sha256:1234567890abcdef".to_owned(),
        substituters: vec![
            "http://ncps.nix-cache.svc.cluster.local:8501".to_owned(),
            "https://cache.nixos.org".to_owned(),
        ],
        trusted_public_keys: vec![
            "nix-cache.home.shdr.ch:AAA=".to_owned(),
            "cache.nixos.org-1:CCC=".to_owned(),
        ],
        store_size_limit: "20Gi".to_owned(),
    }
}

/// Renders the pod of a class with `nix` and `env` on a server whose `[nix]`
/// is `server_nix`.
fn nix_pod(
    class_nix: bool,
    server_nix: Option<daimyo_types::nix::NixConfig>,
    env: &[(&str, &str)],
) -> Value {
    let mut class = class();
    class.nix = class_nix;
    class.env = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 3600,
            owner_task: Some(TASK),
            env: &class.env,
            nix: class.nix,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig {
            nix: server_nix,
            ..SandboxConfig::default()
        },
    ))
    .unwrap()
}

fn env_of(container: &Value) -> std::collections::BTreeMap<String, String> {
    container["env"]
        .as_array()
        .map(|vars| {
            vars.iter()
                .map(|var| {
                    (
                        var["name"].as_str().unwrap().to_owned(),
                        var["value"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn has_mount(container: &Value, name: &str, path: &str, read_only: bool) -> bool {
    container["volumeMounts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|mount| {
            mount["name"] == name
                && mount["mountPath"] == path
                && mount["readOnly"].as_bool().unwrap_or(false) == read_only
        })
}

#[test]
fn an_opted_in_class_gets_the_nix_init_container_store_conf_and_env() {
    let pod = nix_pod(true, Some(nix_config()), &[]);
    let spec = &pod["spec"];

    // install-nix runs as the sandbox uid, so the /nix it initializes is the sandbox's.
    let init = spec["initContainers"].as_array().expect("init containers");
    assert_eq!(init.len(), 1);
    let install = &init[0];
    assert_eq!(install["name"], "install-nix");
    assert_eq!(install["image"], nix_config().image);
    let script = install["command"][2].as_str().unwrap();
    assert_eq!(install["command"][0], "/bin/sh");
    assert!(script.starts_with("/install-nix && "), "{script}");
    assert!(script.ends_with("> /etc/nix/nix.conf"), "{script}");
    let conf = env_of(install)["DAIMYO_NIX_CONF"].clone();
    assert!(conf.contains("experimental-features = nix-command flakes"));
    assert!(conf.contains("sandbox = false"));
    assert!(conf.contains("build-users-group =\n"));
    assert!(conf.contains(
        "substituters = http://ncps.nix-cache.svc.cluster.local:8501 https://cache.nixos.org"
    ));
    assert!(
        conf.contains("trusted-public-keys = nix-cache.home.shdr.ch:AAA= cache.nixos.org-1:CCC=")
    );
    assert_eq!(install["securityContext"]["runAsUser"], 10001);
    assert_eq!(install["securityContext"]["runAsNonRoot"], true);
    assert_eq!(
        install["securityContext"]["allowPrivilegeEscalation"],
        false
    );
    assert!(has_mount(install, "nix-bin", "/opt/daimyo/nix", false));
    assert!(has_mount(install, "nix-store", "/nix", false));
    assert!(has_mount(install, "nix-config", "/etc/nix", false));
    assert_eq!(install["resources"], spec["containers"][0]["resources"]);

    // Volumes: /workspace plus the three Nix emptyDirs; /nix is never under /workspace.
    let volumes = spec["volumes"].as_array().unwrap();
    let names: Vec<&str> = volumes
        .iter()
        .map(|v| v["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["workspace", "nix-bin", "nix-store", "nix-config"]);
    assert_eq!(volumes[1]["emptyDir"]["sizeLimit"], "128Mi");
    assert_eq!(volumes[2]["emptyDir"]["sizeLimit"], "20Gi");
    assert!(volumes[3]["emptyDir"].is_object());
    assert!(!pod.to_string().contains("configMap"));
    assert_eq!(spec["securityContext"]["fsGroup"], 10001);

    // The sandbox container: binary RO, store RW, conf RO, and the Nix env.
    let container = &spec["containers"][0];
    assert!(has_mount(container, "workspace", "/workspace", false));
    assert!(has_mount(container, "nix-bin", "/opt/daimyo/nix", true));
    assert!(has_mount(container, "nix-store", "/nix", false));
    assert!(has_mount(container, "nix-config", "/etc/nix", true));
    let env = env_of(container);
    assert_eq!(env["NIX_CONF_DIR"], "/etc/nix");
    assert_eq!(env["NIX_REMOTE"], "local");
    assert_eq!(
        env["NIX_SSL_CERT_FILE"],
        "/opt/daimyo/nix/etc/ssl/certs/ca-certificates.crt"
    );
    // The image's own PATH survives: execs append the Nix directory to it.
    assert!(!env.contains_key("PATH"));
    assert_eq!(env[manifest::NIX_BIN_ENV], "/opt/daimyo/nix/bin");
    assert!(!pod.to_string().contains("valueFrom"));
}

#[test]
fn a_class_path_gets_the_nix_directory_and_its_own_cert_bundle_is_kept() {
    let pod = nix_pod(
        true,
        Some(nix_config()),
        &[
            ("PATH", "/usr/local/cargo/bin:/usr/bin:/bin"),
            ("NIX_SSL_CERT_FILE", "/etc/ssl/certs/ca.pem"),
            ("NIX_CONF_DIR", "/elsewhere"),
            ("HTTPS_PROXY", "http://egress.internal:3128"),
        ],
    );
    let container = &pod["spec"]["containers"][0];
    let env = env_of(container);
    assert_eq!(
        env["PATH"],
        "/usr/local/cargo/bin:/usr/bin:/bin:/opt/daimyo/nix/bin"
    );
    assert_eq!(env["NIX_SSL_CERT_FILE"], "/etc/ssl/certs/ca.pem");
    assert_eq!(env["NIX_CONF_DIR"], "/etc/nix");
    assert_eq!(env["HTTPS_PROXY"], "http://egress.internal:3128");
    assert!(!env.contains_key(manifest::NIX_BIN_ENV));
    // Each name appears once.
    let names: Vec<&str> = container["env"]
        .as_array()
        .unwrap()
        .iter()
        .map(|var| var["name"].as_str().unwrap())
        .collect();
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(names.len(), unique.len(), "{names:?}");
}

#[test]
fn without_server_nix_or_the_class_opt_in_the_pod_is_unchanged() {
    let plain = nix_pod(false, None, &[]);
    assert_eq!(plain, task_pod(), "nix off renders the ordinary pod");
    assert_eq!(
        nix_pod(false, Some(nix_config()), &[]),
        plain,
        "class not opted in"
    );
    assert_eq!(nix_pod(true, None, &[]), plain, "server has no [nix] image");
    let text = plain.to_string();
    for forbidden in [
        "install-nix",
        "nix-bin",
        "nix-store",
        "nix-config",
        "NIX_",
        "/nix",
    ] {
        assert!(!text.contains(forbidden), "{forbidden} in {text}");
    }
    assert!(plain["spec"].get("initContainers").is_none());
}

#[tokio::test]
async fn a_nix_class_bypasses_warm_pools_only_while_nix_is_configured() {
    use crate::backend::{AgentSandboxBackend, SandboxLaunchRequest, WarmPoolSpec};
    let warm_pools = std::collections::BTreeMap::from([(
        "*/dev".to_owned(),
        WarmPoolSpec {
            template: "dev-sandbox".to_owned(),
            warmpool: None,
        },
    )]);
    let kube =
        kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap())).unwrap();
    let backend = |nix: Option<daimyo_types::nix::NixConfig>| {
        AgentSandboxBackend::new(
            kube.clone(),
            SandboxConfig {
                warm_pools: warm_pools.clone(),
                nix,
                ..SandboxConfig::default()
            },
        )
    };
    let class = class();
    let org = OrgName::new("personal").unwrap();
    let req = SandboxLaunchRequest {
        org: &org,
        id: SANDBOX,
        class: "dev",
        image: IMAGE,
        custom_image: false,
        resources: &class.resources,
        ttl_seconds: 3600,
        expires_at: "2026-12-08T18:00:00Z".parse().unwrap(),
        owner_task: None,
        env: &class.env,
        nix: true,
        runtime_class: None,
        remote_browser: false,
        swarm_pod: None,
    };
    assert!(backend(Some(nix_config())).match_warm_pool(&req).is_none());
    assert!(backend(None).match_warm_pool(&req).is_some());
    let plain = SandboxLaunchRequest { nix: false, ..req };
    assert!(
        backend(Some(nix_config()))
            .match_warm_pool(&plain)
            .is_some()
    );
    let remote_browser = SandboxLaunchRequest {
        remote_browser: true,
        ..plain
    };
    assert!(
        backend(Some(nix_config()))
            .match_warm_pool(&remote_browser)
            .is_none(),
        "remote browser env defaults must bypass pre-warmed templates"
    );
}

/// One scripted answer of the fake Kubernetes API.
#[derive(Clone)]
enum Reply {
    /// An HTTP answer with this status and JSON body.
    Json(u16, Value),
    /// The connection fails before an answer, as hyper's
    /// `client error (SendRequest)` does.
    Drop,
}

/// A kube client whose every request is answered by `script(method, path)`.
fn scripted_kube(
    script: impl Fn(&http::Method, &str) -> Reply + Send + Sync + 'static,
) -> kube::Client {
    let script = std::sync::Arc::new(script);
    let service = tower::service_fn(move |req: http::Request<kube::client::Body>| {
        let reply = script(req.method(), req.uri().path());
        async move {
            match reply {
                Reply::Drop => Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "client error (SendRequest)",
                )),
                Reply::Json(code, body) => Ok(http::Response::builder()
                    .status(code)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap()),
            }
        }
    });
    kube::Client::new(service, "default")
}

/// A sandbox pod in `phase`, with `conditions` and its container waiting
/// for `waiting` when given.
fn pod_status(phase: &str, conditions: Value, waiting: Option<&str>) -> Value {
    let mut status = json!({ "phase": phase, "conditions": conditions });
    if let Some(reason) = waiting {
        status["containerStatuses"] = json!([{
            "name": CONTAINER,
            "image": IMAGE,
            "imageID": "",
            "ready": false,
            "restartCount": 0,
            "state": { "waiting": { "reason": reason } },
        }]);
    }
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": manifest::pod_name(SANDBOX), "namespace": "seven30-tasks" },
        "status": status,
    })
}

fn scheduled() -> Value {
    json!([{ "type": "PodScheduled", "status": "True" }])
}

fn running_pod() -> Value {
    pod_status("Running", scheduled(), None)
}

fn api_status(code: u16) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Status",
        "status": "Failure",
        "message": "etcdserver: request timed out",
        "reason": "ServiceUnavailable",
        "code": code,
    })
}

/// A direct-Pod backend over `script` for pod `GET`s (the create always
/// succeeds), waiting `ready` normally and `image_pull` while pulling.
fn kata_backend(
    ready: Duration,
    image_pull: Duration,
    gets: impl Fn(usize) -> Reply + Send + Sync + 'static,
) -> (
    crate::backend::KataPodSandboxBackend,
    std::sync::Arc<AtomicUsize>,
) {
    let calls = std::sync::Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let kube = scripted_kube(move |method, _path| {
        if method == http::Method::POST {
            Reply::Json(201, pod_status("Pending", json!([]), None))
        } else {
            gets(counted.fetch_add(1, Ordering::SeqCst))
        }
    });
    let backend = crate::backend::KataPodSandboxBackend::new(
        kube,
        SandboxConfig {
            image_pull_timeout: image_pull,
            ..SandboxConfig::default()
        },
    )
    .with_timings(ready, Duration::from_millis(5));
    (backend, calls)
}

async fn launch_direct(backend: &crate::backend::KataPodSandboxBackend) -> crate::Result<String> {
    use crate::backend::{SandboxBackend, SandboxLaunchRequest};
    let class = class();
    let org = OrgName::new("seven30").unwrap();
    backend
        .launch(&SandboxLaunchRequest {
            org: &org,
            id: SANDBOX,
            class: CLASS,
            image: IMAGE,
            custom_image: false,
            resources: &class.resources,
            ttl_seconds: 3600,
            expires_at: "2026-12-08T18:00:00Z".parse().unwrap(),
            owner_task: None,
            env: &class.env,
            nix: false,
            runtime_class: None,
            remote_browser: false,
            swarm_pod: None,
        })
        .await
}

#[tokio::test]
async fn transient_api_errors_while_waiting_are_retried_until_the_pod_runs() {
    let (backend, calls) = kata_backend(Duration::from_secs(5), Duration::ZERO, |n| match n {
        0 | 2 => Reply::Drop,
        1 => Reply::Json(503, api_status(503)),
        3 => Reply::Json(200, pod_status("Pending", scheduled(), None)),
        _ => Reply::Json(200, running_pod()),
    });
    assert_eq!(
        launch_direct(&backend)
            .await
            .expect("the launch rides out the errors"),
        manifest::pod_name(SANDBOX)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn a_lasting_connection_failure_surfaces_at_the_deadline() {
    let (backend, calls) =
        kata_backend(Duration::from_millis(100), Duration::ZERO, |_| Reply::Drop);
    let err = launch_direct(&backend).await.expect_err("never reachable");
    assert!(
        matches!(err, SandboxError::Kube(kube::Error::Service(_))),
        "{err:?}"
    );
    assert!(calls.load(Ordering::SeqCst) > 1, "retried before giving up");
    assert_eq!(
        err.problem().detail.as_deref(),
        Some("kubernetes api connection failed")
    );
}

#[tokio::test]
async fn a_non_transient_api_error_still_fails_at_once() {
    let (backend, calls) = kata_backend(Duration::from_secs(5), Duration::ZERO, |_| {
        Reply::Json(
            403,
            json!({
                "apiVersion": "v1", "kind": "Status", "status": "Failure",
                "message": "forbidden", "reason": "Forbidden", "code": 403,
            }),
        )
    });
    let started = std::time::Instant::now();
    let err = launch_direct(&backend).await.expect_err("forbidden");
    assert!(
        matches!(err, SandboxError::Kube(kube::Error::Api(_))),
        "{err:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn an_unschedulable_pod_fails_fast_with_the_schedulers_message() {
    let message = "0/8 nodes are available: 2 Insufficient cpu, 2 Insufficient memory, 5 node(s) didn't match Pod's node affinity/selector.";
    let (backend, calls) = kata_backend(Duration::from_secs(30), Duration::ZERO, move |_| {
        Reply::Json(
            200,
            pod_status(
                "Pending",
                json!([{
                    "type": "PodScheduled",
                    "status": "False",
                    "reason": "Unschedulable",
                    "message": message,
                }]),
                None,
            ),
        )
    });
    let started = std::time::Instant::now();
    let err = launch_direct(&backend).await.expect_err("unschedulable");
    assert!(started.elapsed() < Duration::from_secs(1), "failed fast");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let SandboxError::Unschedulable { pod, message: got } = &err else {
        panic!("{err:?}");
    };
    assert_eq!(pod, &manifest::pod_name(SANDBOX));
    assert_eq!(got, message);
    let problem = err.problem();
    assert_eq!(
        problem.kind,
        daimyo_types::problem::ProblemKind::Unavailable
    );
    assert!(
        problem
            .detail
            .as_deref()
            .unwrap()
            .contains("Insufficient cpu")
    );
    assert_eq!(problem.extra["retry_after"], 60);
}

#[tokio::test]
async fn an_image_pull_extends_the_deadline_up_to_the_pull_allowance() {
    // Pulling for ~20 polls (~100 ms) against a 30 ms base deadline.
    let (backend, _) = kata_backend(Duration::from_millis(30), Duration::from_secs(5), |n| {
        if n < 20 {
            Reply::Json(
                200,
                pod_status("Pending", scheduled(), Some("ContainerCreating")),
            )
        } else {
            Reply::Json(200, running_pod())
        }
    });
    assert_eq!(
        launch_direct(&backend)
            .await
            .expect("the pull finishes in its allowance"),
        manifest::pod_name(SANDBOX)
    );

    // A pull that outlasts the allowance still fails, naming the pull.
    let (backend, _) = kata_backend(Duration::from_millis(20), Duration::from_millis(80), |_| {
        Reply::Json(
            200,
            pod_status("Pending", scheduled(), Some("ContainerCreating")),
        )
    });
    let started = std::time::Instant::now();
    let err = launch_direct(&backend).await.expect_err("pull too slow");
    assert!(started.elapsed() >= Duration::from_millis(80));
    assert!(err.to_string().contains("image still pulling"), "{err}");
}

#[tokio::test]
async fn a_pending_pod_that_is_not_pulling_keeps_the_base_deadline() {
    let (backend, _) = kata_backend(Duration::from_millis(50), Duration::from_secs(30), |_| {
        // Scheduled but no container being created yet (e.g. a stuck volume).
        Reply::Json(200, pod_status("Pending", scheduled(), None))
    });
    let started = std::time::Instant::now();
    let err = launch_direct(&backend).await.expect_err("never runs");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "no pull extension"
    );
    assert!(err.to_string().contains("did not start within 0s"), "{err}");
}

#[tokio::test]
async fn the_claim_wait_retries_transient_errors_and_fails_fast_when_unschedulable() {
    use crate::backend::{AgentSandboxBackend, SandboxBackend, SandboxLaunchRequest, WarmPoolSpec};
    let claim = |status: Value| {
        json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1alpha1",
            "kind": "SandboxClaim",
            "metadata": { "name": manifest::pod_name(SANDBOX), "namespace": "seven30-tasks" },
            "spec": { "sandboxTemplateRef": { "name": "dev-sandbox" } },
            "status": status,
        })
    };
    let pod_list = |pod: Value| json!({ "apiVersion": "v1", "kind": "PodList", "metadata": {}, "items": [pod] });
    let backend = |unschedulable: bool| {
        let claim_gets = std::sync::Arc::new(AtomicUsize::new(0));
        let kube = scripted_kube(move |method, path| {
            if method == http::Method::POST {
                return Reply::Json(201, claim(json!({})));
            }
            if path.contains("/sandboxclaims/") {
                return match claim_gets.fetch_add(1, Ordering::SeqCst) {
                    0 => Reply::Drop,
                    1 => Reply::Json(503, api_status(503)),
                    _ => Reply::Json(
                        200,
                        claim(json!({ "sandbox": { "name": manifest::pod_name(SANDBOX) } })),
                    ),
                };
            }
            if path.ends_with("/pods") {
                let pod = if unschedulable {
                    pod_status(
                        "Pending",
                        json!([{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "0/8 nodes are available" }]),
                        None,
                    )
                } else {
                    running_pod()
                };
                return Reply::Json(200, pod_list(pod));
            }
            Reply::Json(
                404,
                json!({ "apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404 }),
            )
        });
        AgentSandboxBackend::new(
            kube,
            SandboxConfig {
                warm_pools: std::collections::BTreeMap::from([(
                    "*/dev".to_owned(),
                    WarmPoolSpec {
                        template: "dev-sandbox".to_owned(),
                        warmpool: None,
                    },
                )]),
                ..SandboxConfig::default()
            },
        )
        .with_timings(Duration::from_secs(5), Duration::from_millis(5))
    };
    let class = class();
    let org = OrgName::new("seven30").unwrap();
    let req = SandboxLaunchRequest {
        org: &org,
        id: SANDBOX,
        class: "dev",
        image: IMAGE,
        custom_image: false,
        resources: &class.resources,
        ttl_seconds: 3600,
        expires_at: "2026-12-08T18:00:00Z".parse().unwrap(),
        owner_task: None,
        env: &class.env,
        nix: false,
        runtime_class: None,
        remote_browser: false,
        swarm_pod: None,
    };
    assert_eq!(
        backend(false).launch(&req).await.expect("claimed pod runs"),
        manifest::pod_name(SANDBOX)
    );
    let started = std::time::Instant::now();
    let err = backend(true).launch(&req).await.expect_err("unschedulable");
    assert!(matches!(err, SandboxError::Unschedulable { .. }), "{err:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

/// A swarm-shared class as the owner's swarm VM uses it: pod-level 4 CPU /
/// 8Gi limits over 2 CPU / 4Gi requests, `kata-swarm`, one shared cache.
fn swarm_class() -> SandboxClassSpec {
    SandboxClassSpec {
        resources: Resources {
            cpu: "4".to_owned(),
            memory: "8Gi".to_owned(),
            workspace: "10Gi".to_owned(),
            requests: Some(daimyo_types::crd::ResourceRequests {
                cpu: Some("2".to_owned()),
                memory: Some("4Gi".to_owned()),
            }),
        },
        runtime_class_name: Some("kata-swarm".to_owned()),
        swarm: Some(daimyo_types::crd::SwarmSharedSpec {
            caches: vec![daimyo_types::crd::SharedCache {
                name: "build".to_owned(),
                path: "/cache".to_owned(),
                size: "20Gi".to_owned(),
            }],
            idle_ttl: None,
            ..Default::default()
        }),
        ..class()
    }
}

fn swarm_pod_with_browser(
    class: &SandboxClassSpec,
    containers: u32,
    cfg: &SandboxConfig,
    remote_browser: bool,
) -> Value {
    serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 7200,
            owner_task: None,
            env: &class.env,
            nix: class.nix,
            runtime_class: class.runtime_class_name.as_deref(),
            remote_browser,
            swarm_pod: Some(manifest::SwarmPodLayout {
                swarm: "01JSWARMAAAAAAAAAAAAAAAAAA",
                containers,
                shared: class.swarm.as_ref().unwrap(),
            }),
        },
        cfg,
    ))
    .unwrap()
}

fn swarm_pod(class: &SandboxClassSpec, containers: u32, cfg: &SandboxConfig) -> Value {
    swarm_pod_with_browser(class, containers, cfg, false)
}

fn exec_cfg() -> SandboxConfig {
    SandboxConfig {
        exec_image: "registry.example/daimyo/daimyo-sidecar@sha256:feed".to_owned(),
        ..SandboxConfig::default()
    }
}

#[test]
fn shared_caches_cannot_overlap_private_reset_roots() {
    let mut shared = swarm_class().swarm.unwrap();
    for path in [
        "/tmp",
        "/tmp/build",
        "/var",
        "/var/tmp",
        "/var/tmp/cache",
        "/workspace/home",
    ] {
        shared.caches[0].path = path.to_owned();
        assert!(
            shared.problems().iter().any(|p| p.contains("overlaps")),
            "{path}"
        );
    }
    for path in ["/tmp-cache", "/var/cache", "/var/tmp2"] {
        shared.caches[0].path = path.to_owned();
        assert!(shared.problems().is_empty(), "{path}");
    }
}

#[test]
fn the_swarm_pod_has_one_unbounded_container_per_slot_under_pod_resources() {
    let pod = swarm_pod(&swarm_class(), 3, &exec_cfg());
    let spec = &pod["spec"];
    // The class's runtime class wins over the server's `kata`.
    assert_eq!(spec["runtimeClassName"], "kata-swarm");
    assert_eq!(
        spec["resources"],
        json!({"limits": {"cpu": "4", "memory": "8Gi"}, "requests": {"cpu": "2", "memory": "4Gi"}})
    );
    assert_eq!(spec["restartPolicy"], "Always");
    assert_eq!(spec["automountServiceAccountToken"], false);
    assert_eq!(spec["serviceAccountName"], "");
    assert_eq!(spec["activeDeadlineSeconds"], 7200);
    assert_eq!(
        pod["metadata"]["labels"][manifest::LABEL_SWARM],
        "01JSWARMAAAAAAAAAAAAAAAAAA"
    );
    assert_eq!(pod["metadata"]["labels"][LABEL_SANDBOX], SANDBOX);
    // The label a cluster's git-port allow selects; only swarm pods carry it.
    assert_eq!(
        pod["metadata"]["labels"]["daimyo.shdr.ch/swarm-sandbox"],
        "true"
    );
    assert_eq!(
        manifest::LABEL_SWARM_SANDBOX,
        "daimyo.shdr.ch/swarm-sandbox"
    );

    let containers = spec["containers"].as_array().unwrap();
    let names: Vec<&str> = containers
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["slot-0", "slot-1", "slot-2", "tunnel"]);
    let tunnel = containers.last().unwrap();
    assert_eq!(tunnel["image"], exec_cfg().exec_image);
    assert_eq!(
        tunnel["command"],
        json!([manifest::SIDECAR_IMAGE_BIN, "hold"])
    );
    assert!(tunnel.get("resources").is_none());
    assert!(tunnel.get("volumeMounts").is_none());
    for (slot, container) in containers.iter().take(3).enumerate() {
        assert_eq!(container["image"], IMAGE);
        assert!(
            container.get("resources").is_none(),
            "a member container states no resources of its own: {container}"
        );
        assert_eq!(
            container["command"],
            json!([manifest::EXEC_BIN, "init"]),
            "a reaping init is PID 1"
        );
        // PSA restricted.
        let sc = &container["securityContext"];
        assert_eq!(sc["runAsNonRoot"], true);
        assert_eq!(sc["allowPrivilegeEscalation"], false);
        assert_eq!(sc["capabilities"]["drop"], json!(["ALL"]));
        assert_eq!(sc["seccompProfile"]["type"], "RuntimeDefault");
        let mounts = container["volumeMounts"].as_array().unwrap();
        let mount = |path: &str| {
            mounts
                .iter()
                .find(|m| m["mountPath"] == path)
                .unwrap_or_else(|| panic!("no mount at {path}: {container}"))
                .clone()
        };
        // Each reset root hides the image and is private to this slot.
        for (path, prefix) in [
            ("/workspace", "work"),
            ("/tmp", "tmp"),
            ("/var/tmp", "var-tmp"),
        ] {
            let name = format!("{prefix}-{slot}");
            assert_eq!(mount(path), json!({"mountPath":path,"name":name}));
            let volume = spec["volumes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["name"] == name)
                .unwrap();
            assert_eq!(volume["emptyDir"]["sizeLimit"], "10Gi");
        }
        assert_eq!(mount("/opt/daimyo/bin")["readOnly"], true);
        assert_eq!(mount("/cache")["name"], "cache-build");
        assert!(mount("/cache").get("readOnly").is_none());
        let env = container["env"].as_array().unwrap();
        assert!(env.contains(&json!({"name": "HOME", "value": "/workspace/home"})));
        assert!(
            env.contains(&json!({"name": manifest::SLOT_INDEX_ENV, "value": slot.to_string()}))
        );
        let expected_offset = (slot as u32) * manifest::SLOT_PORT_STRIDE;
        assert!(env.contains(&json!({
            "name": manifest::PORT_OFFSET_ENV,
            "value": expected_offset.to_string()
        })));
        assert!(env.contains(&json!({
            "name": manifest::SLOT_PORT_BASE_ENV,
            "value": (manifest::SLOT_PORT_BASE + expected_offset).to_string()
        })));
    }
    let sc = &spec["securityContext"];
    assert_eq!(sc["runAsNonRoot"], true);
    assert_eq!(sc["seccompProfile"]["type"], "RuntimeDefault");

    let init = spec["initContainers"].as_array().unwrap();
    assert_eq!(init.len(), 1);
    assert_eq!(init[0]["image"], exec_cfg().exec_image);
    assert_eq!(
        init[0]["command"],
        json!([manifest::EXEC_IMAGE_BIN, "install", manifest::EXEC_BIN])
    );
    assert!(init[0].get("resources").is_none());

    let volumes = spec["volumes"].as_array().unwrap();
    assert_eq!(volumes.len(), 1 + 3 * 3 + 1);
    let cache = volumes.iter().find(|v| v["name"] == "cache-build").unwrap();
    assert_eq!(cache["emptyDir"]["sizeLimit"], "20Gi");
    assert!(!pod.to_string().contains("secretKeyRef"));
}

#[test]
fn class_env_cannot_override_slot_managed_port_or_home_env() {
    let mut class = swarm_class();
    class
        .env
        .insert("HOME".to_owned(), "/tmp/override".to_owned());
    class
        .env
        .insert(manifest::SLOT_INDEX_ENV.to_owned(), "99".to_owned());
    class
        .env
        .insert(manifest::PORT_OFFSET_ENV.to_owned(), "0".to_owned());
    class
        .env
        .insert(manifest::SLOT_PORT_BASE_ENV.to_owned(), "1234".to_owned());
    class.env.insert("CUSTOM".to_owned(), "ok".to_owned());
    let pod = swarm_pod(&class, 2, &exec_cfg());
    for (slot, container) in pod["spec"]["containers"]
        .as_array()
        .unwrap()
        .iter()
        .take(2)
        .enumerate()
    {
        let env = container["env"].as_array().unwrap();
        let values = |name: &str| -> Vec<&str> {
            env.iter()
                .filter(|v| v["name"] == name)
                .filter_map(|v| v["value"].as_str())
                .collect()
        };
        assert_eq!(values("CUSTOM"), vec!["ok"]);
        assert_eq!(values("HOME"), vec![manifest::SLOT_HOME]);
        assert_eq!(values(manifest::SLOT_INDEX_ENV), vec![slot.to_string()]);
        let offset = (slot as u32) * manifest::SLOT_PORT_STRIDE;
        assert_eq!(values(manifest::PORT_OFFSET_ENV), vec![offset.to_string()]);
        assert_eq!(
            values(manifest::SLOT_PORT_BASE_ENV),
            vec![(manifest::SLOT_PORT_BASE + offset).to_string()]
        );
    }
}

#[test]
fn a_nix_swarm_pod_shares_one_store_and_installs_nix_without_resources() {
    let mut class = swarm_class();
    class.nix = true;
    let cfg = SandboxConfig {
        nix: Some(daimyo_types::nix::NixConfig::new(
            "registry.example/daimyo/daimyo-nix@sha256:beef",
        )),
        ..exec_cfg()
    };
    let pod = swarm_pod(&class, 2, &cfg);
    let spec = &pod["spec"];
    let init: Vec<&str> = spec["initContainers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        init,
        ["install-exec", daimyo_types::nix::INSTALL_NIX_CONTAINER]
    );
    assert!(spec["initContainers"][1].get("resources").is_none());
    let stores = spec["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["name"] == daimyo_types::nix::NIX_STORE_VOLUME)
        .count();
    assert_eq!(stores, 1);
    for container in spec["containers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["name"].as_str().is_some_and(|n| n.starts_with("slot-")))
    {
        let mounts = container["volumeMounts"].as_array().unwrap();
        assert!(mounts.iter().any(|m| m["mountPath"] == "/nix"));
        assert!(container.get("resources").is_none());
    }
}

#[test]
fn a_standalone_class_can_name_its_runtime_class() {
    let mut class = class();
    class.runtime_class_name = Some("kata-reclaim".to_owned());
    let pod = serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: class.image.as_deref().unwrap(),
            resources: &class.resources,
            ttl_seconds: 60,
            owner_task: None,
            env: &class.env,
            nix: false,
            runtime_class: class.runtime_class_name.as_deref(),
            remote_browser: false,
            swarm_pod: None,
        },
        &SandboxConfig::default(),
    ))
    .unwrap();
    assert_eq!(pod["spec"]["runtimeClassName"], "kata-reclaim");
    assert!(pod["spec"].get("resources").is_none());
}

#[test]
fn has_remote_browser_grant_matches_tunnel_and_browser_mcp_grants_only() {
    use daimyo_types::crd::{GrantSpec, McpGrant, TunnelAuth, TunnelGrant};
    use daimyo_types::tool_policy::{McpTool, ToolPolicy, ToolPolicyEntry};
    use url::Url;

    let base = |name: &str| GrantSpec {
        name: name.to_owned(),
        model: None,
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    };
    let mcp = |name: &str, tools: Option<Vec<McpTool>>| GrantSpec {
        mcp: Some(McpGrant {
            optional: false,
            on_demand: false,
            url: Url::parse("http://mcp.internal:8100/mcp").unwrap(),
            auth: None,
            tools,
            files: None,
            events: None,
        }),
        ..base(name)
    };
    let tunnel = GrantSpec {
        tunnel: Some(TunnelGrant {
            url: Url::parse("wss://deskplane.example/api/tunnel").unwrap(),
            auth: TunnelAuth::TaskToken {
                audience: "deskplane".to_owned(),
            },
            ports: Some(vec![3000]),
        }),
        ..base("deskplane-tunnel")
    };

    assert!(!manifest::has_remote_browser_grant(&[]));
    assert!(!manifest::has_remote_browser_grant(&[base("model")]));
    assert!(manifest::has_remote_browser_grant(&[tunnel]));
    assert!(manifest::has_remote_browser_grant(&[mcp(
        "deskplane-browser",
        None
    )]));
    assert!(manifest::has_remote_browser_grant(&[mcp(
        "web",
        Some(vec![McpTool::Plain("open_browser_sandbox".to_owned())])
    )]));
    assert!(manifest::has_remote_browser_grant(&[mcp(
        "web",
        Some(vec![McpTool::Plain("browser_*".to_owned())])
    )]));
    assert!(manifest::has_remote_browser_grant(&[mcp(
        "web",
        Some(vec![McpTool::Entry(ToolPolicyEntry {
            name: "browser_snapshot".to_owned(),
            policy: ToolPolicy::Ask,
            when: None,
            read_only: false,
        })])
    )]));

    // Denied, empty, or unrelated MCP grants must not match.
    assert!(!manifest::has_remote_browser_grant(&[mcp(
        "deskplane-browser",
        Some(Vec::new())
    )]));
    assert!(!manifest::has_remote_browser_grant(&[mcp(
        "deskplane-browser",
        Some(vec![McpTool::Entry(ToolPolicyEntry {
            name: "*".to_owned(),
            policy: ToolPolicy::Deny,
            when: None,
            read_only: false,
        })])
    )]));
    assert!(!manifest::has_remote_browser_grant(&[mcp(
        "web",
        Some(vec![McpTool::Entry(ToolPolicyEntry {
            name: "open_browser_sandbox".to_owned(),
            policy: ToolPolicy::Deny,
            when: None,
            read_only: false,
        })])
    )]));
    assert!(!manifest::has_remote_browser_grant(&[mcp(
        "github",
        Some(vec![McpTool::Plain("*".to_owned())])
    )]));
    assert!(!manifest::has_remote_browser_grant(&[mcp(
        "deskplane",
        Some(vec![
            McpTool::Plain("search_web".to_owned()),
            McpTool::Plain("scrape".to_owned()),
        ])
    )]));
}

#[test]
fn remote_browser_grant_injects_skip_download_env_on_swarm_and_standalone_pods() {
    let class = swarm_class();
    let with_browser = swarm_pod_with_browser(&class, 2, &exec_cfg(), true);
    let containers = with_browser["spec"]["containers"].as_array().unwrap();
    for container in containers.iter().take(2) {
        let env = env_of(container);
        for (name, value) in manifest::REMOTE_BROWSER_ENV {
            assert_eq!(env.get(name).map(String::as_str), Some(value), "{name}");
        }
    }
    let tunnel = containers.last().unwrap();
    assert!(
        tunnel.get("env").is_none(),
        "tunnel sidecar does not receive slot browser env defaults"
    );

    let without_browser = swarm_pod_with_browser(&class, 2, &exec_cfg(), false);
    for container in without_browser["spec"]["containers"]
        .as_array()
        .unwrap()
        .iter()
        .take(2)
    {
        let env = env_of(container);
        for (name, _) in manifest::REMOTE_BROWSER_ENV {
            assert!(!env.contains_key(name), "unexpected {name}");
        }
    }

    let standalone_class = self::class();
    let standalone = |remote_browser: bool| {
        serde_json::to_value(manifest::sandbox_pod(
            &PodRequest {
                org: &OrgName::new("seven30").unwrap(),
                id: SANDBOX,
                class: CLASS,
                image: standalone_class.image.as_deref().unwrap(),
                resources: &standalone_class.resources,
                ttl_seconds: 3600,
                owner_task: Some(TASK),
                env: &standalone_class.env,
                nix: false,
                runtime_class: None,
                remote_browser,
                swarm_pod: None,
            },
            &SandboxConfig::default(),
        ))
        .unwrap()
    };
    let on = env_of(&standalone(true)["spec"]["containers"][0]);
    for (name, value) in manifest::REMOTE_BROWSER_ENV {
        assert_eq!(on.get(name).map(String::as_str), Some(value), "{name}");
    }
    assert!(standalone(false)["spec"]["containers"][0]["env"].is_null());
}

#[test]
fn class_env_overrides_remote_browser_download_defaults_cleanly() {
    let mut class = swarm_class();
    class.env.insert(
        "PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD".to_owned(),
        "0".to_owned(),
    );
    class.env.insert(
        "CYPRESS_INSTALL_BINARY".to_owned(),
        "/opt/cypress".to_owned(),
    );
    let pod = swarm_pod_with_browser(&class, 1, &exec_cfg(), true);
    let env = pod["spec"]["containers"][0]["env"].as_array().unwrap();
    let values = |name: &str| -> Vec<&str> {
        env.iter()
            .filter(|v| v["name"] == name)
            .filter_map(|v| v["value"].as_str())
            .collect()
    };
    assert_eq!(values("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD"), vec!["0"]);
    assert_eq!(values("PUPPETEER_SKIP_DOWNLOAD"), vec!["true"]);
    assert_eq!(values("CYPRESS_INSTALL_BINARY"), vec!["/opt/cypress"]);

    let mut standalone_class = self::class();
    standalone_class
        .env
        .insert("PUPPETEER_SKIP_DOWNLOAD".to_owned(), "false".to_owned());
    let standalone = serde_json::to_value(manifest::sandbox_pod(
        &PodRequest {
            org: &OrgName::new("seven30").unwrap(),
            id: SANDBOX,
            class: CLASS,
            image: standalone_class.image.as_deref().unwrap(),
            resources: &standalone_class.resources,
            ttl_seconds: 3600,
            owner_task: None,
            env: &standalone_class.env,
            nix: false,
            runtime_class: None,
            remote_browser: true,
            swarm_pod: None,
        },
        &SandboxConfig::default(),
    ))
    .unwrap();
    let env = standalone["spec"]["containers"][0]["env"]
        .as_array()
        .unwrap();
    let svalues = |name: &str| -> Vec<&str> {
        env.iter()
            .filter(|v| v["name"] == name)
            .filter_map(|v| v["value"].as_str())
            .collect()
    };
    assert_eq!(svalues("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD"), vec!["1"]);
    assert_eq!(svalues("PUPPETEER_SKIP_DOWNLOAD"), vec!["false"]);
    assert_eq!(svalues("CYPRESS_INSTALL_BINARY"), vec!["0"]);
}
