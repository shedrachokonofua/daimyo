//! Snapshot of the run pod and the fake backend against the echo agent.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_a2a::{A2aClient, StreamItem, Terminal};
use daimyo_types::contract::{RunContext, RunMessage, env, ports};
use daimyo_types::crd::Resources;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{TriggerInfo, TriggerKind};
use futures_util::StreamExt;
use serde_json::{Value, json};
use url::Url;

use crate::manifest::{
    self, AGENT_CONTAINER, LABEL_AGENT, LABEL_ORG, LABEL_PROJECT, LABEL_RUN, SIDECAR_CONTAINER,
};
use crate::{Backend, FakeBackend, KataConfig, LaunchSpec};

pub(crate) const RUN: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
const GRANTS_TOKEN: &str = "sk-live-do-not-log";

fn spec() -> LaunchSpec {
    LaunchSpec {
        run: RunContext {
            id: RunId::new(RUN).unwrap(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-12").unwrap(),
            config_version: 7,
            deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            session: None,
        },
        image: "registry.example/seven30/marrow@sha256:0123456789abcdef".to_owned(),
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
        },
        env: BTreeMap::from([
            (env::RUN_ID.to_owned(), RUN.to_owned()),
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
            RunId::new(RUN).unwrap(),
            vec![IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: Url::parse("https://litellm.example").unwrap(),
                token: SecretString::new(GRANTS_TOKEN),
            }],
        ),
        config_bundle: json!({"model": "marrow-author"}),
        deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
        sidecar_image: "registry.example/daimyo/sidecar@sha256:fedcba9876543210".to_owned(),
        namespace: "seven30-runs".to_owned(),
        restore: None,
        workspace_readonly_in_sidecar: false,
    }
}

fn config() -> KataConfig {
    KataConfig::new("registry.example/daimyo/sidecar:default")
}

/// Renders the pod with a fixed clock so the deadline is stable.
fn pod_at(now: DateTime<Utc>) -> Value {
    let spec = spec();
    let mut pod = manifest::run_objects(&spec, &config()).pod;
    let seconds = (spec.deadline + chrono::TimeDelta::seconds(300) - now).num_seconds();
    pod.spec.as_mut().unwrap().active_deadline_seconds = Some(seconds);
    serde_json::to_value(pod).unwrap()
}

#[test]
fn the_run_pod_matches_the_spec() {
    let pod = pod_at("2026-10-06T20:15:00Z".parse().unwrap());
    insta::assert_yaml_snapshot!("run-pod", pod);
}

#[test]
fn the_agent_container_never_sees_the_grants() {
    let spec = spec();
    let objects = manifest::run_objects(&spec, &config());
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
        env::mcp_servers_json(&["deskplane"]).unwrap(),
    );
    let objects = manifest::run_objects(&spec, &config());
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
        serde_json::json!([{"name": "deskplane", "url": "http://127.0.0.1:15006/deskplane/mcp"}])
    );
}

#[test]
fn the_pod_carries_the_spec_invariants() {
    let spec = spec();
    let objects = manifest::run_objects(&spec, &config());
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
    assert_eq!(labels.get(LABEL_RUN).map(String::as_str), Some(RUN));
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
    let empty = manifest::run_objects(&spec(), &config());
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
    let secrets = manifest::run_objects(&spec(), &cfg)
        .pod
        .spec
        .unwrap()
        .image_pull_secrets
        .unwrap();
    assert_eq!(secrets.len(), 1);
    assert_eq!(secrets[0].name, "gitlab-registry");
}

#[test]
fn the_secret_and_config_map_hold_the_run_inputs() {
    let objects = manifest::run_objects(&spec(), &config());
    let grants_name = format!("run-{}-grants", RUN.to_lowercase());
    let config_name = format!("run-{}-config", RUN.to_lowercase());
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
        let mut rendered = manifest::run_objects(&spec, &config()).pod;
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
    let message = RunMessage {
        operation: OperationName::new("say").unwrap(),
        input: json!({"text": "hello"}),
        run: spec().run,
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

#[cfg(test)]
mod kube;
