//! Snapshot of the task pod and the fake backend against the echo agent.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_a2a::{A2aClient, StreamItem, Terminal};
use daimyo_types::contract::{TaskContext, TaskMessage, env, ports};
use daimyo_types::crd::Resources;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures_util::StreamExt;
use serde_json::{Value, json};
use url::Url;

use crate::manifest::{
    self, AGENT_CONTAINER, LABEL_AGENT, LABEL_ORG, LABEL_PROJECT, LABEL_TASK, SIDECAR_CONTAINER,
};
use crate::{Backend, FakeBackend, KataConfig, LaunchSpec};

pub(crate) const TASK: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
const GRANTS_TOKEN: &str = "sk-live-do-not-log";

fn spec() -> LaunchSpec {
    LaunchSpec {
        task: TaskContext {
            id: TaskId::new(TASK).unwrap(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-12").unwrap(),
            config_version: 7,
            deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            session: None,
            resume: None,
        },
        image: "registry.example/seven30/marrow@sha256:0123456789abcdef".to_owned(),
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
        },
        env: BTreeMap::from([
            (env::TASK_ID.to_owned(), TASK.to_owned()),
            (
                env::MODEL_BASE_URL.to_owned(),
                format!("http://127.0.0.1:{}/v1", ports::MODEL),
            ),
            (
                env::GIT_BASE_URL.to_owned(),
                format!("http://127.0.0.1:{}", ports::GIT),
            ),
            (
                env::API_URL.to_owned(),
                format!("http://127.0.0.1:{}", ports::API),
            ),
            (env::WORKSPACE.to_owned(), "/workspace".to_owned()),
            (env::CONFIG.to_owned(), "/run/config/bundle.json".to_owned()),
            (
                env::TRACEPARENT.to_owned(),
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned(),
            ),
        ]),
        grants: GrantsFile::new(
            TaskId::new(TASK).unwrap(),
            vec![IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: Url::parse("https://litellm.example").unwrap(),
                token: SecretString::new(GRANTS_TOKEN),
            }],
        ),
        config_bundle: json!({"model": "marrow-author"}),
        deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
        sidecar_image: "registry.example/daimyo/sidecar@sha256:fedcba9876543210".to_owned(),
        namespace: "seven30-tasks".to_owned(),
        restore: None,
        journal_restore: None,
        files: None,
        workspace_readonly_in_sidecar: false,
    }
}

fn config() -> KataConfig {
    KataConfig::new("registry.example/daimyo/sidecar:default")
}

/// Renders the pod with a fixed clock so the deadline is stable.
fn pod_at(now: DateTime<Utc>) -> Value {
    let spec = spec();
    let mut pod = manifest::task_objects(&spec, &config()).pod;
    let seconds = (spec.deadline + chrono::TimeDelta::seconds(300) - now).num_seconds();
    pod.spec.as_mut().unwrap().active_deadline_seconds = Some(seconds);
    serde_json::to_value(pod).unwrap()
}

#[test]
fn the_task_pod_matches_the_spec() {
    let pod = pod_at("2026-10-06T20:15:00Z".parse().unwrap());
    insta::assert_yaml_snapshot!("task-pod", pod);
}

/// Regression (J-D10): the sidecar had no env, so it could neither continue
/// the task's trace nor export its spans.
#[test]
fn the_sidecar_gets_the_task_trace_and_the_exporter() {
    let spec = spec();
    let cfg = KataConfig {
        otlp_traces_endpoint: Some("http://collector:4318/v1/traces".to_owned()),
        ..config()
    };
    let pod = manifest::task_objects(&spec, &cfg).pod;
    let sidecar = pod
        .spec
        .unwrap()
        .init_containers
        .unwrap()
        .into_iter()
        .find(|container| container.name == SIDECAR_CONTAINER)
        .expect("the native sidecar");
    let vars: BTreeMap<String, String> = sidecar
        .env
        .expect("the sidecar has env")
        .into_iter()
        .map(|var| (var.name, var.value.expect("literal values only")))
        .collect();
    assert_eq!(vars[env::TRACEPARENT], spec.env[env::TRACEPARENT]);
    assert_eq!(
        vars[env::OTLP_TRACES_ENDPOINT],
        "http://collector:4318/v1/traces"
    );
}

#[test]
fn the_agent_container_never_sees_the_grants() {
    let spec = spec();
    let objects = manifest::task_objects(&spec, &config());
    let rendered = serde_json::to_value(&objects.pod).unwrap();
    let agent = &rendered["spec"]["containers"][0];

    assert_eq!(agent["name"], AGENT_CONTAINER);
    let mounts = agent["volumeMounts"].as_array().unwrap();
    assert!(mounts.iter().all(|mount| mount["name"] != "grants"));
    assert!(
        agent["env"]
            .as_array()
            .unwrap()
            .iter()
            .all(|var| var.get("valueFrom").is_none())
    );
    assert!(
        !rendered.to_string().contains(GRANTS_TOKEN),
        "the grants token leaked into the pod"
    );

    let sidecar = &rendered["spec"]["initContainers"][0];
    assert_eq!(sidecar["name"], SIDECAR_CONTAINER);
    assert_eq!(sidecar["restartPolicy"], "Always");
    assert_eq!(sidecar["volumeMounts"][0]["name"], "grants");
}

#[test]
fn the_mcp_servers_env_reaches_the_agent_container() {
    use daimyo_types::contract::env;

    let mut spec = spec();
    spec.env.insert(
        env::MCP_SERVERS.to_owned(),
        env::mcp_servers_json(&["web"]).unwrap(),
    );
    let objects = manifest::task_objects(&spec, &config());
    let rendered = serde_json::to_value(&objects.pod).unwrap();
    let agent = &rendered["spec"]["containers"][0];
    let value = agent["env"]
        .as_array()
        .unwrap()
        .iter()
        .find(|var| var["name"] == env::MCP_SERVERS)
        .and_then(|var| var["value"].as_str())
        .expect("DAIMYO_MCP_SERVERS is on the agent container");
    let parsed: serde_json::Value = serde_json::from_str(value).unwrap();
    assert_eq!(
        parsed,
        serde_json::json!([{"name": "web", "url": "http://127.0.0.1:15006/web/mcp"}])
    );
}

#[test]
fn the_pod_carries_the_spec_invariants() {
    let spec = spec();
    let objects = manifest::task_objects(&spec, &config());
    let pod = objects.pod.spec.unwrap();

    assert_eq!(pod.runtime_class_name.as_deref(), Some("kata"));
    assert_eq!(pod.restart_policy.as_deref(), Some("Never"));
    assert_eq!(pod.automount_service_account_token, Some(false));
    assert!(pod.active_deadline_seconds.unwrap() > 0);

    let labels = objects.pod.metadata.labels.unwrap();
    assert_eq!(labels.get(LABEL_ORG).map(String::as_str), Some("seven30"));
    assert_eq!(
        labels.get(LABEL_PROJECT).map(String::as_str),
        Some("marrow")
    );
    assert_eq!(labels.get(LABEL_AGENT).map(String::as_str), Some("marrow"));
    assert_eq!(labels.get(LABEL_TASK).map(String::as_str), Some(TASK));
    assert!(objects.pod.metadata.owner_references.is_none());

    let agent = &pod.containers[0];
    let workspace = agent
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .find(|mount| mount.name == "workspace")
        .unwrap();
    assert_eq!(workspace.mount_path, "/workspace");
    let volume = pod
        .volumes
        .unwrap()
        .into_iter()
        .find(|volume| volume.name == "workspace")
        .unwrap();
    assert_eq!(volume.empty_dir.unwrap().size_limit.unwrap().0, "4Gi");

    let context = agent.security_context.as_ref().unwrap();
    assert_eq!(context.allow_privilege_escalation, Some(false));
    assert_eq!(context.read_only_root_filesystem, Some(true));
    assert_eq!(
        context
            .capabilities
            .as_ref()
            .unwrap()
            .drop
            .as_deref()
            .unwrap(),
        ["ALL"]
    );
}
#[test]
fn pull_secrets_land_on_the_pod() {
    let empty = manifest::task_objects(&spec(), &config());
    assert!(
        empty
            .pod
            .spec
            .as_ref()
            .unwrap()
            .image_pull_secrets
            .is_none()
    );
    let mut cfg = config();
    cfg.image_pull_secrets = vec!["gitlab-registry".to_owned()];
    let secrets = manifest::task_objects(&spec(), &cfg)
        .pod
        .spec
        .unwrap()
        .image_pull_secrets
        .unwrap();
    assert_eq!(secrets.len(), 1);
    assert_eq!(secrets[0].name, "gitlab-registry");
}

#[test]
fn the_secret_and_config_map_hold_the_task_inputs() {
    let objects = manifest::task_objects(&spec(), &config());
    let grants_name = format!("task-{}-grants", TASK.to_lowercase());
    let config_name = format!("task-{}-config", TASK.to_lowercase());
    assert_eq!(
        objects.secret.metadata.name.as_deref(),
        Some(grants_name.as_str())
    );
    let grants = objects.secret.data.unwrap().remove("grants.json").unwrap();
    assert!(String::from_utf8(grants.0).unwrap().contains(GRANTS_TOKEN));
    assert_eq!(
        objects.config_map.metadata.name.as_deref(),
        Some(config_name.as_str())
    );
    assert_eq!(
        objects
            .config_map
            .data
            .unwrap()
            .get("bundle.json")
            .map(String::as_str),
        Some("{\"model\":\"marrow-author\"}")
    );
}

#[test]
fn a_session_pod_restores_then_mounts_the_workspace_read_only() {
    let mut spec = spec();
    spec.restore = Some(
        Url::parse("https://s3.example/sessions/workspace-3.tar.zst?X-Amz-Signature=abc").unwrap(),
    );
    spec.workspace_readonly_in_sidecar = true;
    let pod = {
        let mut rendered = manifest::task_objects(&spec, &config()).pod;
        let seconds = (spec.deadline + chrono::TimeDelta::seconds(300)
            - "2026-10-06T20:15:00Z".parse::<DateTime<Utc>>().unwrap())
        .num_seconds();
        rendered.spec.as_mut().unwrap().active_deadline_seconds = Some(seconds);
        serde_json::to_value(rendered).unwrap()
    };
    insta::assert_yaml_snapshot!("session-pod", pod);
}

#[tokio::test]
async fn fake_backend_serves_the_echo_agent() {
    let backend = FakeBackend::new();
    let (handle, url) = backend.start(&spec()).await.unwrap();

    let client = A2aClient::new(reqwest::Client::new(), url.clone());
    assert!(client.ready().await.unwrap());
    let message = TaskMessage {
        operation: OperationName::new("say").unwrap(),
        input: json!({"text": "hello"}),
        task: spec().task,
    };
    let mut stream = client.message_stream(&message).await.unwrap();
    let mut saw_event = false;
    let mut terminal = None;
    while let Some(item) = stream.next().await {
        match item.unwrap() {
            StreamItem::Started { .. } => {}
            StreamItem::Event(_) => saw_event = true,
            StreamItem::Terminal(done) => terminal = Some(done),
        }
    }
    assert!(saw_event);
    assert!(
        matches!(terminal, Some(Terminal::Result(value)) if value == json!({"echo": {"text": "hello"}}))
    );

    assert_eq!(backend.locate(&handle).await.unwrap().as_ref(), Some(&url));
    backend.finish(&handle).await.unwrap();
    assert_eq!(backend.locate(&handle).await.unwrap(), None);
    // Finishing twice is a no-op.
    backend.finish(&handle).await.unwrap();
}

/// A ResourceQuota denial of the task pod is a transient lack of capacity,
/// so the engine retries the launch instead of failing the task (§8.3).
#[test]
fn a_quota_rejection_is_a_capacity_error() {
    fn api_error(code: u16, message: &str) -> ::kube::Error {
        let status: ::kube::core::Status = serde_json::from_value(json!({
            "status": "Failure",
            "code": code,
            "reason": "Forbidden",
            "message": message,
        }))
        .expect("status decodes");
        ::kube::Error::Api(Box::new(status))
    }
    let quota = "pods \"task-01m4hrc8\" is forbidden: exceeded quota: namespace-quota, \
                 requested: requests.cpu=500m, used: requests.cpu=7650m, limited: requests.cpu=8";
    let error = crate::kata::create_error(api_error(403, quota));
    assert!(error.is_capacity(), "{error}");
    assert!(error.to_string().contains("exceeded quota"), "{error}");

    let denied =
        crate::kata::create_error(api_error(403, "pods is forbidden: violates PodSecurity"));
    assert!(
        !denied.is_capacity(),
        "other denials stay permanent: {denied}"
    );
}

/// The E3 cold-start regression: the exec status frame's `status` is the
/// word `Success`, never a number, so every snapshot that exited 0 was read
/// as exit 1. These are the frames the apiserver sends on the v5 exec
/// protocol's error channel.
#[test]
fn exec_status_frames_carry_the_exit_code() {
    let frame =
        |value: serde_json::Value| -> k8s_openapi::apimachinery::pkg::apis::meta::v1::Status {
            serde_json::from_value(value).expect("status frame decodes")
        };
    let success = frame(json!({"metadata": {}, "status": "Success"}));
    assert_eq!(crate::kata::exit_code(&success), Some(0));

    let exited = frame(json!({
        "metadata": {},
        "status": "Failure",
        "message": "command terminated with non-zero exit code: error executing command [/daimyo-sidecar snapshot], exit code 3",
        "reason": "NonZeroExitCode",
        "details": {"causes": [{"reason": "ExitCode", "message": "3"}]},
    }));
    assert_eq!(crate::kata::exit_code(&exited), Some(3));

    let broken = frame(json!({
        "metadata": {},
        "status": "Failure",
        "message": "container daimyo-sidecar not found in pod task-x",
        "reason": "InternalError",
    }));
    assert_eq!(
        crate::kata::exit_code(&broken),
        None,
        "a failure without an exit code is no exit code"
    );
}

#[cfg(test)]
mod kube;

#[test]
fn a_pod_with_file_inputs_fetches_them_before_the_agent_starts() {
    let mut spec = spec();
    spec.files = Some(
        json!([{
            "url": "https://s3.example/users/ada/n.txt?X-Amz-Signature=abc",
            "path": "n.txt",
        }])
        .to_string(),
    );
    let pod = manifest::task_objects(&spec, &config()).pod;
    let init = pod.spec.unwrap().init_containers.unwrap();
    let names: Vec<&str> = init.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec![manifest::INPUTS_CONTAINER, SIDECAR_CONTAINER]);

    let fetch = init
        .iter()
        .find(|c| c.name == manifest::INPUTS_CONTAINER)
        .expect("the inputs container");
    let command = fetch.command.as_ref().expect("it runs the sidecar");
    assert!(
        command.iter().any(|arg| arg == "inputs"),
        "it runs the sidecar inputs command: {command:?}"
    );
    assert!(
        command.iter().any(|arg| arg == "/workspace/inputs"),
        "{command:?}"
    );
    // The presigned list rides in the argv, so this container holds no
    // credential of its own and cannot reach outside the URLs it was handed.
    assert!(
        command
            .iter()
            .any(|arg| arg.contains("X-Amz-Signature=abc")),
        "{command:?}"
    );
    let mounts = fetch
        .volume_mounts
        .as_ref()
        .expect("it mounts the workspace");
    assert!(
        mounts
            .iter()
            .any(|m| m.mount_path == "/workspace" && m.read_only == Some(false)),
        "the inputs container writes the workspace"
    );
}

#[test]
fn the_workspace_restore_runs_before_the_file_inputs_are_fetched() {
    let mut spec = spec();
    spec.restore = Some(Url::parse("https://s3.example/sessions/w-3.tar.zst").unwrap());
    spec.files = Some(json!([{"url": "https://s3.example/n.txt", "path": "n.txt"}]).to_string());
    let pod = manifest::task_objects(&spec, &config()).pod;
    let init = pod.spec.unwrap().init_containers.unwrap();
    let names: Vec<&str> = init.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "restore-workspace",
            manifest::INPUTS_CONTAINER,
            SIDECAR_CONTAINER
        ]
    );
}

#[test]
fn a_pod_without_file_inputs_has_no_fetch_container() {
    let pod = manifest::task_objects(&spec(), &config()).pod;
    let init = pod.spec.unwrap().init_containers.unwrap();
    let names: Vec<&str> = init.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec![SIDECAR_CONTAINER]);
}
