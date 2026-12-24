//! Snapshot of the task pod and the fake backend against the echo agent.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_a2a::{A2aClient, StreamItem, Terminal};
use daimyo_types::contract::{TaskContext, TaskMessage, env, ports};
use daimyo_types::crd::{ResourceRequests, Resources};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::memory::{self, BaselineDoc, MemoryAccess, MemorySync, SyncMount};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use futures_util::StreamExt;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use serde_json::{Value, json};
use url::Url;

use crate::manifest::{
    self, AGENT_CONTAINER, LABEL_AGENT, LABEL_ORG, LABEL_PROJECT, LABEL_TASK, SIDECAR_CONTAINER,
};
use crate::{Backend, FakeBackend, KataConfig, LaunchSpec, SIDECAR_BIN};

pub(crate) const TASK: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";

const GRANTS_TOKEN: &str = "sk-live-do-not-log";

fn spec() -> LaunchSpec {
    LaunchSpec {
        runtime: crate::Runtime::Pod,
        target: crate::LaunchTarget {
            workload: Workload::Task(TaskId::new(TASK).unwrap()),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
        },
        image: "registry.example/seven30/marrow@sha256:0123456789abcdef".to_owned(),
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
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
            Workload::Task(TaskId::new(TASK).unwrap()),
            vec![IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: Url::parse("https://litellm.example").unwrap(),
                token: SecretString::new(GRANTS_TOKEN),
                fallbacks: Default::default(),
                gateway: false,
                models: Vec::new(),
            }],
        ),
        config_bundle: json!({"model": "marrow-author"}),
        deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
        sidecar_image: "registry.example/daimyo/sidecar@sha256:fedcba9876543210".to_owned(),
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
fn launch_labels_name_the_agent_and_the_workload() {
    use daimyo_types::ids::SessionId;

    use crate::LaunchLabels;

    let task = spec();
    assert_eq!(
        LaunchLabels::of(&task),
        LaunchLabels {
            org: "seven30",
            agent: "marrow",
            workload: "task",
        }
    );
    // A session pod is `session` until it has something to restore.
    let mut session = spec();
    session.target.workload = Workload::Session(SessionId::new(TASK).unwrap());
    assert_eq!(LaunchLabels::of(&session).workload, "session");
    session.restore = Some(Url::parse("https://example.invalid/workspace.tar.zst").unwrap());
    assert_eq!(LaunchLabels::of(&session).workload, "resume");
    for labels in [LaunchLabels::of(&task), LaunchLabels::of(&session)] {
        assert!(crate::LAUNCH_WORKLOADS.contains(&labels.workload));
    }
}

#[test]
fn the_task_pod_matches_the_spec() {
    let pod = pod_at("2026-10-06T20:15:00Z".parse().unwrap());
    insta::assert_yaml_snapshot!("task-pod", pod);
}

#[test]
fn git_attribution_follows_agent_then_org_then_the_per_agent_user() {
    use daimyo_types::crd::{GitAuthor, GitConfig, GitIdentityMode};

    let git = |identity, author: Option<(&str, &str)>| GitConfig {
        base_url: None,
        identity,
        allowed_repos: vec![],
        author: author.map(|(name, email)| GitAuthor {
            name: name.to_owned(),
            email: email.to_owned(),
        }),
    };
    let org_author = Some(("Org Bot", "org@noreply.example"));
    let agent_author = || {
        Some(GitAuthor {
            name: "Cicada".to_owned(),
            email: "cicada@noreply.example".to_owned(),
        })
    };
    for (git, agent_author, domain, expected) in [
        // No git config and no agent author: nothing is set.
        (None, None, None, None),
        (Some(git(GitIdentityMode::OrgToken, None)), None, None, None),
        // The agent's author applies with or without an org git config.
        (
            None,
            agent_author(),
            None,
            Some(("Cicada", "cicada@noreply.example")),
        ),
        // The agent's author wins over the org's, in both modes.
        (
            Some(git(GitIdentityMode::OrgToken, org_author)),
            agent_author(),
            None,
            Some(("Cicada", "cicada@noreply.example")),
        ),
        (
            Some(git(GitIdentityMode::PerAgent, org_author)),
            agent_author(),
            None,
            Some(("Cicada", "cicada@noreply.example")),
        ),
        // The agent's author wins over the per-agent user.
        (
            Some(git(GitIdentityMode::PerAgent, None)),
            agent_author(),
            Some("bots.example"),
            Some(("Cicada", "cicada@noreply.example")),
        ),
        // The org's author applies in both modes without an agent author.
        (
            Some(git(GitIdentityMode::OrgToken, org_author)),
            None,
            None,
            Some(("Org Bot", "org@noreply.example")),
        ),
        (
            Some(git(GitIdentityMode::PerAgent, org_author)),
            None,
            Some("bots.example"),
            Some(("Org Bot", "org@noreply.example")),
        ),
        // A per-agent org with no author commits as the agent's user.
        (
            Some(git(GitIdentityMode::PerAgent, None)),
            None,
            None,
            Some(("daimyo_seven30_marrow", "marrow.seven30@daimyo.invalid")),
        ),
        (
            Some(git(GitIdentityMode::PerAgent, None)),
            None,
            Some("bots.example"),
            Some(("daimyo_seven30_marrow", "marrow.seven30@bots.example")),
        ),
    ] {
        let mut spec = spec();
        crate::git_identity_env(
            &mut spec.env,
            &spec.target,
            git.as_ref(),
            agent_author.as_ref(),
            domain,
        );
        let pod = manifest::task_objects(&spec, &config()).pod;
        let containers = pod.spec.unwrap().containers;
        let agent = containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .unwrap();
        let vars: BTreeMap<_, _> = agent
            .env
            .as_ref()
            .unwrap()
            .iter()
            .map(|v| (v.name.as_str(), v.value.as_deref().unwrap()))
            .collect();
        for name in ["GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"] {
            assert_eq!(
                vars.get(name).copied(),
                expected.map(|(n, _)| n),
                "{git:?} {agent_author:?}"
            );
        }
        for name in ["GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"] {
            assert_eq!(
                vars.get(name).copied(),
                expected.map(|(_, e)| e),
                "{git:?} {agent_author:?}"
            );
        }
    }
}

#[test]
fn kubernetes_grant_mounts_a_credential_free_kubeconfig() {
    let mut spec = spec();
    spec.grants.grants.push(IssuedGrant::Kubernetes {
        name: "cluster".to_owned(),
        upstream: Url::parse("https://private-kubernetes.example").unwrap(),
        ca_pem: "private-cluster-ca".to_owned(),
        token: SecretString::new("private-kubernetes-token"),
    });
    spec.env
        .insert("KUBECONFIG".to_owned(), "/wrong/path".to_owned());
    let objects = manifest::task_objects(&spec, &config());
    let rendered = serde_json::to_value(&objects.pod).unwrap();
    assert_eq!(
        rendered["metadata"]["labels"]["daimyo.shdr.ch/kubernetes"],
        "true"
    );
    let agent = &rendered["spec"]["containers"][0];
    let kube_env: Vec<_> = agent["env"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|var| var["name"] == "KUBECONFIG")
        .collect();
    assert_eq!(kube_env.len(), 1);
    assert_eq!(kube_env[0]["value"], "/run/daimyo/kubeconfig");
    let mount = agent["volumeMounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|mount| mount["mountPath"] == "/run/daimyo/kubeconfig")
        .unwrap();
    assert_eq!(
        mount,
        &json!({
            "name": "config",
            "mountPath": "/run/daimyo/kubeconfig",
            "subPath": "kubeconfig",
            "readOnly": true,
        })
    );
    let volumes = rendered["spec"]["volumes"].as_array().unwrap();
    let carriers: Vec<_> = volumes
        .iter()
        .filter(|volume| volume.to_string().contains("kubeconfig"))
        .map(|volume| volume["name"].as_str().unwrap())
        .collect();
    assert_eq!(carriers, vec!["config"], "reuse the existing config volume");
    let config = volumes
        .iter()
        .find(|volume| volume["name"] == "config")
        .unwrap();
    assert!(
        config["configMap"]["items"]
            .as_array()
            .unwrap()
            .contains(&json!({"key": "kubeconfig", "path": "kubeconfig"}))
    );
    let data = objects.config_map.data.unwrap();
    let kubeconfig: Value = serde_json::from_str(&data["kubeconfig"]).unwrap();
    assert_eq!(
        kubeconfig,
        json!({
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [{"name": "daimyo", "cluster": {"server": "http://127.0.0.1:15009"}}],
            "contexts": [{"name": "daimyo", "context": {"cluster": "daimyo"}}],
            "current-context": "daimyo",
            "users": []
        })
    );
    for secret in [
        "private-kubernetes-token",
        "private-cluster-ca",
        "private-kubernetes.example",
    ] {
        assert!(!rendered.to_string().contains(secret));
        assert!(!serde_json::to_string(&data).unwrap().contains(secret));
    }
    assert!(
        agent["volumeMounts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|mount| mount["name"] != "grants")
    );
    assert_eq!(rendered["spec"]["automountServiceAccountToken"], false);
}

#[test]
fn without_kubernetes_grant_no_kubernetes_access_is_configured() {
    let objects = manifest::task_objects(&spec(), &config());
    let rendered = serde_json::to_value(&objects.pod).unwrap();
    assert!(
        rendered["metadata"]["labels"]
            .get("daimyo.shdr.ch/kubernetes")
            .is_none()
    );
    let agent = &rendered["spec"]["containers"][0];
    assert!(
        agent["env"]
            .as_array()
            .unwrap()
            .iter()
            .all(|var| var["name"] != "KUBECONFIG")
    );
    assert!(
        agent["volumeMounts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|mount| mount["mountPath"] != "/run/daimyo/kubeconfig")
    );
    assert!(!objects.config_map.data.unwrap().contains_key("kubeconfig"));
    let config = rendered["spec"]["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|volume| volume["name"] == "config")
        .unwrap();
    assert_eq!(
        config["configMap"]["items"],
        json!([{"key": "bundle.json", "path": "bundle.json"}])
    );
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
    for gateway in [false, true] {
        let mut spec = spec();
        spec.grants = GrantsFile::new(
            Workload::Task(TaskId::new(TASK).unwrap()),
            vec![IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: Url::parse(if gateway {
                    "https://gateway.example/v1"
                } else {
                    "https://litellm.example"
                })
                .unwrap(),
                token: SecretString::new(GRANTS_TOKEN),
                fallbacks: Default::default(),
                gateway,
                models: if gateway {
                    vec!["tier/strong".to_owned()]
                } else {
                    Vec::new()
                },
            }],
        );
        let objects = manifest::task_objects(&spec, &config());
        let secret_text = serde_json::to_string(&objects.secret).unwrap();
        assert!(
            secret_text.contains("grants.json"),
            "gateway={gateway}: secret must carry grants.json"
        );
        let config_map_text = serde_json::to_string(&objects.config_map).unwrap();
        assert!(
            !config_map_text.contains(GRANTS_TOKEN),
            "gateway={gateway}: grants token leaked into config map"
        );
        let rendered = serde_json::to_value(&objects.pod).unwrap();
        let agent = &rendered["spec"]["containers"][0];

        assert_eq!(agent["name"], AGENT_CONTAINER);
        let mounts = agent["volumeMounts"].as_array().unwrap();
        assert!(mounts.iter().all(|mount| mount["name"] != "grants"));
        assert!(mounts.iter().all(|mount| mount["name"] != "grants-live"));
        assert!(
            agent["env"]
                .as_array()
                .unwrap()
                .iter()
                .all(|var| var.get("valueFrom").is_none())
        );
        assert!(
            !rendered.to_string().contains(GRANTS_TOKEN),
            "gateway={gateway}: the grants token leaked into the pod"
        );

        let sidecar = &rendered["spec"]["initContainers"][0];
        assert_eq!(sidecar["name"], SIDECAR_CONTAINER);
        assert_eq!(sidecar["restartPolicy"], "Always");
        assert_eq!(sidecar["volumeMounts"][0]["name"], "grants");
    }
}

/// A renewed grants file is installed into an in-memory emptyDir only the
/// sidecar mounts (`daimyo-sidecar install-grants`): the credentials never
/// reach a disk and the agent never sees them.
#[test]
fn the_live_grants_volume_is_memory_backed_and_sidecar_only() {
    for session in [false, true] {
        let mut spec = spec();
        spec.workspace_readonly_in_sidecar = session;
        if session {
            spec.restore =
                Some(Url::parse("https://s3.example/sessions/workspace-3.tar.zst").unwrap());
        }
        let rendered = serde_json::to_value(manifest::task_objects(&spec, &config()).pod).unwrap();

        let volumes = rendered["spec"]["volumes"].as_array().unwrap();
        let live: Vec<_> = volumes
            .iter()
            .filter(|volume| volume["name"] == "grants-live")
            .collect();
        assert_eq!(live.len(), 1, "session={session}");
        assert_eq!(live[0]["emptyDir"]["medium"], "Memory");
        assert_eq!(live[0]["emptyDir"]["sizeLimit"], "1Mi");

        let mut holders = Vec::new();
        let containers = rendered["spec"]["containers"]
            .as_array()
            .unwrap()
            .iter()
            .chain(rendered["spec"]["initContainers"].as_array().unwrap());
        for container in containers {
            for mount in container["volumeMounts"].as_array().into_iter().flatten() {
                if mount["name"] == "grants-live" {
                    holders.push(container["name"].as_str().unwrap().to_owned());
                    assert_eq!(mount["mountPath"], "/grants-live");
                    assert_ne!(mount["readOnly"], true, "install-grants writes here");
                }
            }
        }
        assert_eq!(holders, vec![SIDECAR_CONTAINER], "session={session}");
    }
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
    assert_eq!(pod.priority_class_name, None);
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

/// Regression (D3 / #13): the agent container keeps a read-only root
/// filesystem while mounting a size-bounded, disk-backed per-pod `emptyDir`
/// at `/tmp`, isolated from the sidecar, init containers, result-reader, and
/// workspace snapshots.
#[test]
fn the_agent_container_gets_an_isolated_disk_backed_tmp_volume() {
    let cmd = daimyo_types::command_task::CommandTaskSpec {
        class: "default".to_owned(),
        image: "registry.example/tool@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
        command: vec!["/bin/sh".to_owned(), "-c".to_owned(), "echo ok > /tmp/out".to_owned()],
        input: json!({}),
        result_path: "/workspace/output/result.json".to_owned(),
        resources: daimyo_types::crd::Resources::default(),
        effective_deadline_secs: 60,
        env: BTreeMap::new(),
        grants: Vec::new(),
        principal_groups: Vec::new(),
    };

    for (label, workspace_size, is_session, is_pvc, is_command, with_nix) in [
        ("task", "4Gi", false, false, false, false),
        ("session-with-nix", "6Gi", true, false, false, true),
        ("pvc-session", "3Gi", true, true, false, false),
        ("command", "2Gi", false, false, true, false),
    ] {
        let mut launch = if is_session { memory_spec() } else { spec() };
        launch.resources.workspace = workspace_size.to_owned();
        launch.workspace_readonly_in_sidecar = is_session;
        if is_pvc {
            launch.workspace = crate::WorkspaceVolume::Pvc {
                claim_name: crate::workspace_pvc_name(&launch.target.workload),
                from_snapshot: None,
                storage_class: "ceph-rbd".to_owned(),
                size: workspace_size.to_owned(),
            };
        }
        let mut cfg = config();
        if with_nix {
            cfg.nix = Some(crate::NixConfig::new("registry.example/daimyo-nix:main"));
        }
        let pod = if is_command {
            manifest::command_task_objects(&launch, &cmd, &cfg).pod
        } else {
            manifest::task_objects(&launch, &cfg).pod
        };
        let pod_spec = pod.spec.expect("pod spec");

        let pod_sc = pod_spec.security_context.expect("pod security context");
        assert_eq!(pod_sc.fs_group, Some(65534), "{label}");
        assert_eq!(pod_sc.run_as_user, Some(65534), "{label}");

        let tmp_vols: Vec<_> = pod_spec
            .volumes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|v| v.name == "tmp")
            .collect();
        assert_eq!(tmp_vols.len(), 1, "{label}: exactly one tmp volume");
        let empty_dir = tmp_vols[0].empty_dir.as_ref().expect("tmp is emptyDir");
        assert_eq!(
            empty_dir.medium, None,
            "{label}: tmp emptyDir must be disk-backed, not Memory"
        );
        assert_eq!(
            empty_dir.size_limit.as_ref().map(|q| q.0.as_str()),
            Some(workspace_size),
            "{label}: tmp sizeLimit tracks resources.workspace"
        );

        let agent = pod_spec
            .containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .expect("agent container");
        assert_eq!(
            agent
                .security_context
                .as_ref()
                .and_then(|sc| sc.read_only_root_filesystem),
            Some(true),
            "{label}: agent root filesystem stays read-only"
        );
        let agent_tmp: Vec<_> = agent
            .volume_mounts
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|m| m.name == "tmp" || m.mount_path == "/tmp")
            .collect();
        assert_eq!(agent_tmp.len(), 1, "{label}: single /tmp mount on agent");
        assert_eq!(agent_tmp[0].name, "tmp", "{label}");
        assert_eq!(agent_tmp[0].mount_path, "/tmp", "{label}");
        assert_eq!(agent_tmp[0].read_only, Some(false), "{label}");
        assert_eq!(agent_tmp[0].sub_path, None, "{label}");

        for other in pod_spec
            .containers
            .iter()
            .filter(|c| c.name != AGENT_CONTAINER)
            .chain(pod_spec.init_containers.iter().flatten())
        {
            for mount in other.volume_mounts.as_deref().unwrap_or_default() {
                assert!(
                    mount.name != "tmp"
                        && mount.mount_path != "/tmp"
                        && !mount_is_nested_under(&mount.mount_path, "/tmp"),
                    "{label}: {} must not mount tmp (found {} at {})",
                    other.name,
                    mount.name,
                    mount.mount_path
                );
            }
        }
    }
}

/// The agent container reserves what `resources.requests` asks for and keeps
/// the limits unchanged; without explicit requests, each request is its limit.
#[test]
fn the_agent_container_requests_its_resources_without_changing_the_limits() {
    let mut spec = spec();
    let pod = manifest::task_objects(&spec, &config()).pod;
    let resources = pod.spec.unwrap().containers[0]
        .resources
        .clone()
        .expect("the agent has resources");
    assert_eq!(
        resources.requests, resources.limits,
        "without requests, each request is its limit"
    );

    spec.resources.requests = Some(ResourceRequests {
        cpu: Some("250m".to_owned()),
        memory: Some("1Gi".to_owned()),
    });
    let pod = manifest::task_objects(&spec, &config()).pod;
    let resources = pod.spec.unwrap().containers[0]
        .resources
        .clone()
        .expect("the agent has resources");
    let requests = resources.requests.expect("the pod has requests");
    assert_eq!(requests["cpu"], Quantity("250m".to_owned()));
    assert_eq!(requests["memory"], Quantity("1Gi".to_owned()));
    let limits = resources.limits.expect("the pod has limits");
    assert_eq!(limits["cpu"], Quantity("1".to_owned()));
    assert_eq!(limits["memory"], Quantity("2Gi".to_owned()));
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
fn the_pod_carries_the_configured_priority_class() {
    let mut cfg = config();
    cfg.priority_class = "aether-app".to_owned();
    let pod = manifest::task_objects(&spec(), &cfg).pod.spec.unwrap();
    assert_eq!(pod.priority_class_name.as_deref(), Some("aether-app"));

    let mut session = spec();
    session.workspace_readonly_in_sidecar = true;
    let session_pod = manifest::task_objects(&session, &cfg).pod.spec.unwrap();
    assert_eq!(
        session_pod.priority_class_name.as_deref(),
        Some("aether-app")
    );
}

#[test]
fn server_agent_call_limits_reach_the_sidecar_grants_secret() {
    let mut launch = spec();
    launch.grants.agent_call_limits = daimyo_types::grants::AgentCallLimits {
        concurrent: 2,
        total: 7,
    };
    let objects = manifest::task_objects(&launch, &config());
    let bytes = &objects.secret.data.as_ref().unwrap()["grants.json"].0;
    let delivered: GrantsFile = serde_json::from_slice(bytes).unwrap();
    assert_eq!(delivered.agent_call_limits, launch.grants.agent_call_limits);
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

#[test]
fn a_session_sidecar_mounts_the_live_workspace_separately() {
    for files in [
        None,
        Some(
            json!([{
                "url": "https://s3.example/n.txt", "path": "n.txt"
            }])
            .to_string(),
        ),
    ] {
        let mut spec = spec();
        spec.workspace_readonly_in_sidecar = true;
        spec.files = files;
        let pod = manifest::task_objects(&spec, &config()).pod.spec.unwrap();
        let security = pod.security_context.unwrap();
        assert_eq!(security.fs_group, security.run_as_group);
        assert!(
            security.fs_group.is_some(),
            "the workspace inherits group-writable emptyDir mode"
        );
        let init = pod.init_containers.unwrap();
        let sidecar = init
            .iter()
            .find(|container| container.name == SIDECAR_CONTAINER)
            .unwrap();
        assert_eq!(
            sidecar
                .security_context
                .as_ref()
                .unwrap()
                .read_only_root_filesystem,
            Some(true)
        );
        let mounts = sidecar.volume_mounts.as_ref().unwrap();
        let workspace = mounts
            .iter()
            .find(|mount| mount.mount_path == "/workspace")
            .unwrap();
        assert_eq!(workspace.read_only, Some(true));
        assert_eq!(workspace.sub_path, None);
        let live_workspace = mounts
            .iter()
            .find(|mount| mount.mount_path == "/live-workspace")
            .unwrap();
        assert_eq!(
            live_workspace.name, workspace.name,
            "same volume as the agent's workspace"
        );
        assert_eq!(
            live_workspace.sub_path, None,
            "Kata must alias the whole workspace"
        );
        assert_eq!(live_workspace.read_only, Some(false));
        let writable_workspace: Vec<_> = mounts
            .iter()
            .filter(|mount| mount.name == workspace.name && mount.read_only != Some(true))
            .map(|mount| mount.mount_path.as_str())
            .collect();
        assert_eq!(writable_workspace, vec!["/live-workspace"]);
        if spec.files.is_none() {
            assert_eq!(init.len(), 1, "empty-input pods need no extra init command");
        }
    }
}

fn mount_is_nested_under(child: &str, parent: &str) -> bool {
    let child = std::path::Path::new(child);
    let parent = std::path::Path::new(parent);
    child != parent && child.starts_with(parent)
}

#[test]
fn mount_nesting_compares_path_components() {
    assert!(mount_is_nested_under("/workspace/inputs", "/workspace"));
    assert!(mount_is_nested_under(
        "/workspace/inputs/nested",
        "/workspace/"
    ));
    assert!(!mount_is_nested_under("/workspace-inputs", "/workspace"));
    assert!(!mount_is_nested_under("/inputs", "/workspace"));
    assert!(!mount_is_nested_under("/workspace", "/workspace"));
}

#[test]
fn rendered_pods_never_nest_writable_mounts_under_read_only_mounts() {
    // Include the native sidecar and every fetch/restore init container,
    // with and without the session workspace and read/write memory stores.
    for with_memory in [false, true] {
        for session in [false, true] {
            for with_inputs in [false, true] {
                for readonly_slots in [
                    Vec::new(),
                    vec!["asgn-1/design".to_owned(), "asgn-1/assets".to_owned()],
                ] {
                    for with_journal in [false, true] {
                        for with_nix in [false, true] {
                            let mut spec = if with_memory { memory_spec() } else { spec() };
                            spec.workspace_readonly_in_sidecar = session;
                            spec.readonly_input_slots = readonly_slots.clone();
                            spec.files = with_inputs.then(|| {
                                json!([{"url": "https://s3.example/n.txt", "path": "n.txt"}])
                                    .to_string()
                            });
                            if with_journal {
                                spec.journal_restore = Some(crate::spec::JournalRestore {
                                    manifest: Url::parse(
                                        "https://s3.example/journal/manifest.json",
                                    )
                                    .unwrap(),
                                    objects: vec![
                                        Url::parse("https://s3.example/journal/1.tar.zst").unwrap(),
                                    ],
                                });
                            }
                            let mut cfg = config();
                            if with_nix {
                                cfg.nix =
                                    Some(crate::NixConfig::new("registry.example/daimyo-nix:main"));
                            }
                            let pod = manifest::task_objects(&spec, &cfg).pod.spec.unwrap();
                            for container in pod
                                .containers
                                .iter()
                                .chain(pod.init_containers.iter().flatten())
                            {
                                let mounts = container.volume_mounts.as_deref().unwrap_or_default();
                                for writable in
                                    mounts.iter().filter(|mount| mount.read_only != Some(true))
                                {
                                    for read_only in
                                        mounts.iter().filter(|mount| mount.read_only == Some(true))
                                    {
                                        assert!(
                                            !mount_is_nested_under(
                                                &writable.mount_path,
                                                &read_only.mount_path,
                                            ),
                                            "container {} nests writable {} under read-only {} (memory={with_memory}, session={session}, inputs={with_inputs}, readonly_slots={readonly_slots:?}, journal={with_journal}, nix={with_nix})",
                                            container.name,
                                            writable.mount_path,
                                            read_only.mount_path,
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn fake_backend_serves_the_echo_agent() {
    let backend = FakeBackend::new();
    let (handle, url) = backend.start(&spec()).await.unwrap();

    let client = A2aClient::new(reqwest::Client::new(), url.clone());
    assert!(client.ready().await.unwrap());
    let spec = spec();
    let message = TaskMessage {
        operation: OperationName::new("say").unwrap(),
        input: json!({"text": "hello"}),
        task: TaskContext {
            id: spec.target.workload.task().unwrap().clone(),
            org: spec.target.org.clone(),
            project: spec.target.project.clone(),
            agent: spec.target.agent.clone(),
            revision: RevisionId::new("r-12").unwrap(),
            config_version: 7,
            deadline: spec.deadline,
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: std::collections::BTreeMap::new(),
        },
    };
    let mut stream = client.message_stream(&message).await.unwrap();
    let mut saw_event = false;
    let mut terminal = None;
    while let Some(item) = stream.next().await {
        match item.unwrap() {
            StreamItem::Started { .. } => {}
            StreamItem::Event(_) => saw_event = true,
            StreamItem::TextDelta(_) => {}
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
    let init = pod.spec.as_ref().unwrap().init_containers.as_ref().unwrap();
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
        "the legacy inputs container writes the workspace"
    );
}

#[test]
fn the_workspace_restore_runs_before_the_file_inputs_are_fetched() {
    let mut spec = spec();
    spec.restore = Some(Url::parse("https://s3.example/sessions/w-3.tar.zst").unwrap());
    spec.files = Some(json!([{"url": "https://s3.example/n.txt", "path": "n.txt"}]).to_string());

    // By default 2+ sidecar init steps collapse into one `bootstrap` container
    // (which restores the workspace before writing `/workspace/inputs`).
    let pod = manifest::task_objects(&spec, &config()).pod;
    let init = pod.spec.as_ref().unwrap().init_containers.as_ref().unwrap();
    let names: Vec<&str> = init.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![manifest::BOOTSTRAP_CONTAINER, SIDECAR_CONTAINER]
    );
    let cmd = init[0].command.as_ref().unwrap();
    assert!(cmd.iter().any(|arg| arg == "--restore-url"));
    assert!(cmd.iter().any(|arg| arg == "--inputs-list"));

    // Legacy sequential order remains available when `combined_bootstrap` is disabled.
    let mut legacy = config();
    legacy.combined_bootstrap = false;
    let pod = manifest::task_objects(&spec, &legacy).pod;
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

/// Mounted claims (§11c.4) are volumes of the pod's own namespace, mounted at
/// `/mnt/<name>` in the agent container and, with the same access, in the
/// sidecar, which is what reads or writes a file a tool call names there
/// (§9.6). No init container sees them, and they sit outside `/workspace`.
#[test]
fn mounted_claims_reach_the_agent_and_the_sidecar_read_only_by_default() {
    use daimyo_types::mounts::AgentMount;
    for session in [false, true] {
        let mut spec = memory_spec();
        spec.workspace_readonly_in_sidecar = session;
        spec.mounts = vec![
            AgentMount {
                name: "media".to_owned(),
                claim: "media-library".to_owned(),
                read_only: true,
                sub_path: None,
            },
            AgentMount {
                name: "exports".to_owned(),
                claim: "agent-exports".to_owned(),
                read_only: false,
                sub_path: Some("archivist/out".to_owned()),
            },
        ];
        let pod = manifest::task_objects(&spec, &config()).pod;
        let rendered = pod.spec.as_ref().unwrap();

        let volumes = rendered.volumes.as_ref().unwrap();
        for (name, claim, read_only) in [
            ("mnt-media", "media-library", true),
            ("mnt-exports", "agent-exports", false),
        ] {
            let volume = volumes
                .iter()
                .find(|volume| volume.name == name)
                .unwrap_or_else(|| panic!("the {name} volume"));
            let source = volume.persistent_volume_claim.as_ref().unwrap();
            assert_eq!(source.claim_name, claim);
            assert_eq!(source.read_only, Some(read_only));
        }
        let names: Vec<&str> = volumes.iter().map(|volume| volume.name.as_str()).collect();
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(
            unique.len(),
            names.len(),
            "no volume name repeats: {names:?}"
        );

        let init = rendered.init_containers.as_ref().unwrap();
        let mounts_of = |container: &k8s_openapi::api::core::v1::Container| {
            container
                .volume_mounts
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|mount| mount.name.starts_with("mnt-"))
                .map(|mount| (mount.mount_path, mount.read_only, mount.sub_path))
                .collect::<Vec<_>>()
        };
        let expected = vec![
            ("/mnt/media".to_owned(), Some(true), None),
            (
                "/mnt/exports".to_owned(),
                Some(false),
                Some("archivist/out".to_owned()),
            ),
        ];
        assert_eq!(mounts_of(&rendered.containers[0]), expected);
        for container in init {
            if container.name == SIDECAR_CONTAINER {
                assert_eq!(mounts_of(container), expected, "session: {session}");
                let vars = container.env.clone().unwrap_or_default();
                let mounts = vars
                    .iter()
                    .find(|var| var.name == env::MOUNTS)
                    .and_then(|var| var.value.clone())
                    .expect("the sidecar is told the mounts");
                assert_eq!(
                    serde_json::from_str::<Value>(&mounts).unwrap(),
                    json!([
                        {"name": "media", "path": "/mnt/media", "readOnly": true},
                        {"name": "exports", "path": "/mnt/exports", "readOnly": false},
                    ])
                );
            } else {
                assert!(
                    mounts_of(container).is_empty(),
                    "{} mounts no claim",
                    container.name
                );
            }
        }
    }

    // Without mounts the pod carries neither the volumes nor the variable.
    let pod = manifest::task_objects(&spec(), &config()).pod;
    let rendered = serde_json::to_string(&pod).unwrap();
    assert!(!rendered.contains("persistentVolumeClaim"));
    assert!(!rendered.contains(env::MOUNTS));
}

/// A task pod with two memory stores attached (§11c.3): `notes`, which the
/// agent writes, and `refs`, which it only reads. A saved workspace is
/// restored and a file input is fetched too, so the whole init order is
/// pinned: restore-workspace → fetch-memory → fetch-inputs → sidecar.
fn memory_spec() -> LaunchSpec {
    let mut spec = spec();
    spec.restore = Some(
        Url::parse("https://s3.example/sessions/workspace-3.tar.zst?X-Amz-Signature=abc").unwrap(),
    );
    spec.files = Some(
        json!([{
            "path": "n.txt",
            "url": "https://s3.example/users/ada/n.txt?X-Amz-Signature=abc",
        }])
        .to_string(),
    );
    spec.memory_fetch = Some(
        json!([
            {
                "path": "notes/plan.md",
                "url": "https://s3.example/memory/notes/plan.md?X-Amz-Signature=abc",
            },
            {
                "path": "refs/api.md",
                "url": "https://s3.example/memory/refs/api.md?X-Amz-Signature=def",
            },
        ])
        .to_string(),
    );
    spec.grants = spec.grants.with_memory(MemorySync {
        bucket: "daimyo-seven30".to_owned(),
        token: SecretString::new("sync-token"),
        interval_secs: 60,
        storage: None,
        mounts: vec![
            SyncMount {
                store: "notes".to_owned(),
                dir: memory::mount_dir("notes"),
                access: MemoryAccess::Write,
                prefix: "memory/notes/".to_owned(),
                baseline: vec![BaselineDoc {
                    path: "plan.md".to_owned(),
                    sha256: "5f70bf18a086007016e948b04aed3b82103a36bea41755b6cddfaf10ace3c6ef"
                        .to_owned(),
                    size_bytes: 41,
                }],
            },
            SyncMount {
                store: "refs".to_owned(),
                dir: memory::mount_dir("refs"),
                access: MemoryAccess::Read,
                prefix: "memory/refs/".to_owned(),
                baseline: vec![],
            },
        ],
    });
    spec
}

/// The fixture stores' volume names: sha256("notes") starts `ab5a…`,
/// sha256("refs") starts `e812…`.
const NOTES_VOLUME: &str = "mem-notes-ab5a";
const REFS_VOLUME: &str = "mem-refs-e812";

#[test]
fn a_pod_with_memory_mounts_fetches_and_mounts_the_stores() {
    let spec = memory_spec();
    let mut built = manifest::task_objects(&spec, &config()).pod;
    let seconds = (spec.deadline + chrono::TimeDelta::seconds(300)
        - "2026-10-06T20:15:00Z".parse::<DateTime<Utc>>().unwrap())
    .num_seconds();
    built.spec.as_mut().unwrap().active_deadline_seconds = Some(seconds);
    let pod = serde_json::to_value(&built).unwrap();
    let rendered = built.spec.as_ref().unwrap();

    // One capped emptyDir per mounted store (§17: 256 MiB each).
    let volumes = rendered.volumes.as_ref().unwrap();
    for name in [NOTES_VOLUME, REFS_VOLUME] {
        let volume = volumes
            .iter()
            .find(|volume| volume.name == name)
            .unwrap_or_else(|| panic!("the {name} volume"));
        assert_eq!(
            volume
                .empty_dir
                .as_ref()
                .unwrap()
                .size_limit
                .as_ref()
                .unwrap()
                .0,
            "256Mi"
        );
    }

    // With combined_bootstrap (default), restore + memory + inputs collapse
    // into one `bootstrap` init container ahead of the native sidecar.
    let init = rendered.init_containers.as_ref().unwrap();
    let names: Vec<&str> = init
        .iter()
        .map(|container| container.name.as_str())
        .collect();
    assert_eq!(
        names,
        vec![manifest::BOOTSTRAP_CONTAINER, SIDECAR_CONTAINER]
    );

    let boot = init
        .iter()
        .find(|container| container.name == manifest::BOOTSTRAP_CONTAINER)
        .expect("the combined bootstrap container");
    let command = boot.command.as_ref().expect("it runs the sidecar");
    assert_eq!(command[0], SIDECAR_BIN);
    assert_eq!(command[1], "bootstrap");
    assert!(command.windows(2).any(|w| w
        == [
            "--memory-list",
            spec.memory_fetch.as_deref().expect("the fetch list")
        ]));
    assert!(
        command
            .windows(2)
            .any(|w| w == ["--memory-dir", memory::MEMORY_ROOT])
    );
    // The bootstrap container writes workspace, spool, and every memory store.
    let mounts = boot.volume_mounts.as_ref().expect("it mounts the stores");
    assert_eq!(
        mounts
            .iter()
            .map(|mount| (
                mount.name.as_str(),
                mount.mount_path.as_str(),
                mount.read_only
            ))
            .collect::<Vec<_>>(),
        vec![
            ("workspace", "/workspace", Some(false)),
            ("sidecar-spool", "/sidecar-spool", Some(false)),
            (NOTES_VOLUME, "/memory/notes", Some(false)),
            (REFS_VOLUME, "/memory/refs", Some(false)),
        ]
    );

    // With combined_bootstrap disabled, the legacy 3-step sequential order holds.
    let mut legacy = config();
    legacy.combined_bootstrap = false;
    let legacy_pod = manifest::task_objects(&spec, &legacy).pod;
    let legacy_init = legacy_pod
        .spec
        .as_ref()
        .unwrap()
        .init_containers
        .as_ref()
        .unwrap();
    let legacy_names: Vec<&str> = legacy_init.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        legacy_names,
        vec![
            "restore-workspace",
            manifest::MEMORY_CONTAINER,
            manifest::INPUTS_CONTAINER,
            SIDECAR_CONTAINER,
        ]
    );
    let legacy_fetch = legacy_init
        .iter()
        .find(|container| container.name == manifest::MEMORY_CONTAINER)
        .expect("the fetch-memory container");
    let expected: [String; 6] = [
        SIDECAR_BIN,
        "inputs",
        "--list",
        spec.memory_fetch.as_deref().expect("the fetch list"),
        "--dir",
        memory::MEMORY_ROOT,
    ]
    .map(str::to_owned);
    assert_eq!(legacy_fetch.command.as_ref().unwrap(), &expected);

    // The sidecar mounts only the writable store: it diffs that mount
    // against the baseline, syncs it back and brings it up to date (§11c.3).
    let sidecar = init
        .iter()
        .find(|container| container.name == SIDECAR_CONTAINER)
        .expect("the native sidecar");
    let memory_mounts = sidecar
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .filter(|mount| mount.name.starts_with("mem-"))
        .map(|mount| {
            (
                mount.name.as_str(),
                mount.mount_path.as_str(),
                mount.read_only,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        memory_mounts,
        vec![(NOTES_VOLUME, "/memory/notes", Some(false))]
    );

    // The agent writes the write store and only reads the read store.
    let agent = &rendered.containers[0];
    assert_eq!(agent.name, AGENT_CONTAINER);
    let memory_mounts = agent
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .filter(|mount| mount.name.starts_with("mem-"))
        .map(|mount| {
            (
                mount.name.as_str(),
                mount.mount_path.as_str(),
                mount.read_only,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        memory_mounts,
        vec![
            (NOTES_VOLUME, "/memory/notes", Some(false)),
            (REFS_VOLUME, "/memory/refs", Some(true)),
        ]
    );

    insta::assert_yaml_snapshot!("memory-pod", pod);
}

/// The stores stay mounted without a fetch list: an empty store has nothing
/// to presign, but the agent may still write documents the sidecar syncs up,
/// so only the init container is gated on `memory_fetch` (§11c.3).
#[test]
fn a_pod_without_a_fetch_list_still_mounts_the_stores() {
    let mut spec = memory_spec();
    spec.memory_fetch = None;
    let pod = manifest::task_objects(&spec, &config()).pod;
    let rendered = pod.spec.as_ref().unwrap();
    let names: Vec<&str> = rendered
        .init_containers
        .as_ref()
        .unwrap()
        .iter()
        .map(|container| container.name.as_str())
        .collect();
    assert!(
        !names.contains(&manifest::MEMORY_CONTAINER),
        "no fetch without a list: {names:?}"
    );
    let volumes = rendered.volumes.as_ref().unwrap();
    assert!(volumes.iter().any(|volume| volume.name == NOTES_VOLUME));
    assert!(volumes.iter().any(|volume| volume.name == REFS_VOLUME));
}

/// Volume names are DNS-1123 labels even for the longest store names, and
/// two stores sharing the kept prefix stay distinct (§11c.3).
#[test]
fn memory_volume_names_are_valid_distinct_labels() {
    fn assert_label(name: &str) {
        assert!(name.len() <= 63, "{name} is {} bytes", name.len());
        assert!(
            name.bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'),
            "{name}"
        );
        let edge = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        assert!(
            edge(name.as_bytes()[0]) && edge(name.as_bytes()[name.len() - 1]),
            "{name}"
        );
    }

    let longest = manifest::memory_volume_name(&"s".repeat(memory::MAX_STORE_BYTES));
    assert_label(&longest);
    assert_eq!(longest.len(), 60, "{longest}");

    let prefix = "m".repeat(51);
    let one = manifest::memory_volume_name(&format!("{prefix}-one"));
    let two = manifest::memory_volume_name(&format!("{prefix}-two"));
    assert_label(&one);
    assert_label(&two);
    assert_ne!(one, two, "stores sharing a prefix stay distinct");
    assert_eq!(&one[..56], &two[..56], "the shared prefix is kept");
}

#[test]
fn a_pod_still_pending_at_the_readiness_timeout_is_a_capacity_shortage() {
    let pod = serde_json::from_value(json!({
        "metadata": {"name": "task-x"},
        "status": {"phase": "Pending", "conditions": [{
            "type": "PodScheduled", "status": "False", "reason": "Unschedulable"
        }]}
    }))
    .unwrap();
    assert!(crate::kata::pod_pending(&pod));
}

#[test]
fn scheduled_and_noncapacity_pending_pods_fail_readiness() {
    for status in [
        json!({"phase": "Running"}),
        json!({"phase": "Pending", "conditions": [{"type": "PodScheduled", "status": "True"}]}),
        json!({"phase": "Pending", "conditions": [{
            "type": "PodScheduled", "status": "False", "reason": "SchedulingGated"
        }]}),
    ] {
        let pod = serde_json::from_value(json!({"metadata": {}, "status": status})).unwrap();
        assert!(!crate::kata::pod_pending(&pod));
    }
    let pod = serde_json::from_value(json!({
        "metadata": {}, "spec": {"containers": [], "nodeName": "worker"},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    assert!(!crate::kata::pod_pending(&pod));
}

#[test]
fn image_and_container_errors_are_not_capacity_including_sidecars() {
    for field in ["containerStatuses", "initContainerStatuses"] {
        for reason in [
            "ImagePullBackOff",
            "ErrImagePull",
            "InvalidImageName",
            "CreateContainerConfigError",
            "CrashLoopBackOff",
        ] {
            let mut status = json!({"phase": "Pending"});
            status[field] = json!([{
                "name": "container", "image": "agent:1", "imageID": "",
                "ready": false, "restartCount": 0,
                "state": {"waiting": {"reason": reason}}
            }]);
            let pod = serde_json::from_value(json!({"metadata": {}, "status": status})).unwrap();
            assert!(!crate::kata::pod_pending(&pod), "{field}: {reason}");
        }
    }
}

#[test]
fn scheduled_pods_keep_the_300_second_readiness_timeout() {
    assert_eq!(
        crate::kata::START_TIMEOUT,
        std::time::Duration::from_secs(300)
    );
}

/// A fetch list too long for one argument is mounted as a file (§11c.2,
/// §11c.3). Linux refuses to start a program with an argument over 128 KiB,
/// so a pod whose init container carried a few hundred presigned URLs in its
/// command never started. The long list rides in the grants Secret,
/// compressed, and the init container that needs it mounts that one key and
/// is told the file; a short list stays an argument.
#[test]
fn a_fetch_list_too_long_for_an_argument_is_mounted_as_a_file() {
    let long: Vec<Value> = (0..400)
        .map(|n| {
            json!({
                "path": format!("dream/conversations/{n:03}-session.md"),
                "url": format!(
                    "https://s3.example/b/users/ada/dreams/d/conversations/{n:03}-session.md?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key%2F20261123%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261123T101041Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature={}",
                    format!("{n:064x}")
                ),
            })
        })
        .collect();
    let long = Value::Array(long).to_string();
    assert!(long.len() > manifest::MAX_LIST_ARG_BYTES);
    let mut spec = memory_spec();
    let short = spec.memory_fetch.clone().expect("the memory list");
    spec.files = Some(long.clone());
    // Default combined bootstrap passes the oversized inputs list as a mounted
    // file while keeping the short memory list inline.
    let objects = manifest::task_objects(&spec, &config());
    let init = objects
        .pod
        .spec
        .as_ref()
        .and_then(|pod| pod.init_containers.as_ref())
        .expect("init containers");
    let boot = init
        .iter()
        .find(|container| container.name == manifest::BOOTSTRAP_CONTAINER)
        .expect("the bootstrap init container");
    let boot_cmd = boot.command.as_ref().expect("it runs the sidecar");
    assert!(
        boot_cmd
            .windows(2)
            .any(|w| w == ["--inputs-list-file", "/fetch/inputs.json.zst"])
    );
    assert!(
        boot_cmd
            .windows(2)
            .any(|w| w == ["--memory-list", short.as_str()])
    );
    assert!(
        boot_cmd.iter().all(|arg| arg.len() < 128 * 1024),
        "no argument is too long to start"
    );
    assert!(
        boot.volume_mounts
            .as_ref()
            .expect("mounts")
            .iter()
            .any(|mount| mount.mount_path == "/fetch" && mount.read_only == Some(true))
    );

    // Legacy separate init containers also mount only the oversized list.
    let mut legacy = config();
    legacy.combined_bootstrap = false;
    let objects = manifest::task_objects(&spec, &legacy);

    let init = objects
        .pod
        .spec
        .as_ref()
        .and_then(|pod| pod.init_containers.as_ref())
        .expect("init containers");
    let container = |name: &str| {
        init.iter()
            .find(|container| container.name == name)
            .expect("the init container")
    };
    let inputs = container(manifest::INPUTS_CONTAINER);
    let command = inputs.command.as_ref().expect("it runs the sidecar");
    assert_eq!(
        command[1..],
        [
            "inputs",
            "--list-file",
            "/fetch/inputs.json.zst",
            "--dir",
            "/workspace/inputs"
        ]
        .map(str::to_owned)
    );
    assert!(
        command.iter().all(|arg| arg.len() < 128 * 1024),
        "no argument is too long to start"
    );
    let mounts = inputs.volume_mounts.as_ref().expect("mounts");
    let fetch = mounts
        .iter()
        .find(|mount| mount.mount_path == "/fetch")
        .expect("the list is mounted");
    assert_eq!(fetch.read_only, Some(true));

    // The Secret holds the list under that key, and the volume projects that
    // key alone: the grants file is not in it.
    let data = objects.secret.data.as_ref().expect("secret data");
    let packed = &data.get("inputs.json.zst").expect("the packed list").0;
    assert_eq!(
        zstd::decode_all(packed.as_slice()).expect("it unpacks"),
        long.as_bytes()
    );
    assert!(packed.len() < long.len() / 4, "{} bytes", packed.len());
    let volume = objects
        .pod
        .spec
        .as_ref()
        .and_then(|pod| pod.volumes.as_ref())
        .and_then(|volumes| volumes.iter().find(|volume| volume.name == fetch.name))
        .expect("the fetch volume");
    let secret = volume.secret.as_ref().expect("a secret volume");
    assert_eq!(secret.secret_name, objects.secret.metadata.name);
    let keys: Vec<&str> = secret
        .items
        .as_ref()
        .expect("items")
        .iter()
        .map(|item| item.key.as_str())
        .collect();
    assert_eq!(keys, ["inputs.json.zst"]);

    // The short memory list is still an argument and mounts no list.
    let memory = container(manifest::MEMORY_CONTAINER);
    let command = memory.command.as_ref().expect("it runs the sidecar");
    assert_eq!(command[2..4], ["--list".to_owned(), short]);
    assert!(!data.contains_key("memory.json.zst"));
    assert!(
        memory
            .volume_mounts
            .as_ref()
            .expect("mounts")
            .iter()
            .all(|mount| mount.mount_path != "/fetch")
    );
}

#[tokio::test]
async fn fake_grants_reservation_does_not_start_an_agent_and_keeps_uid_until_finish() {
    let backend = FakeBackend::new();
    let spec = spec();
    let binding = backend.prepare_grants(&spec.target).await.unwrap();
    let handle = crate::Handle(json!({"task": spec.target.workload.to_string()}));
    assert!(backend.locate(&handle).await.unwrap().is_none());
    assert!(
        backend
            .grants(spec.target.workload.to_string().as_str())
            .is_none()
    );
    assert_eq!(backend.prepare_grants(&spec.target).await.unwrap(), binding);
    let (handle, _) = backend.start(&spec).await.unwrap();
    assert_eq!(backend.grant_binding(&handle).await.unwrap(), binding);
    assert_eq!(
        backend
            .grants(spec.target.workload.to_string().as_str())
            .unwrap(),
        spec.grants
    );
    backend.finish(&handle).await.unwrap();
    assert!(backend.grant_binding(&handle).await.is_err());
    assert_ne!(
        backend.prepare_grants(&spec.target).await.unwrap().uid,
        binding.uid
    );
}

#[test]
fn unconfigured_nix_adds_no_init_container_volumes_or_env() {
    let objects = manifest::task_objects(&spec(), &config());
    let data = objects.config_map.data.expect("configmap data");
    assert!(!data.contains_key(manifest::NIX_CONFIG_KEY));

    let pod = objects.pod.spec.expect("pod spec");
    let init = pod.init_containers.expect("init containers");
    assert!(
        init.iter()
            .all(|container| container.name != manifest::INSTALL_NIX_CONTAINER)
    );
    let volumes = pod.volumes.expect("volumes");
    for forbidden in ["nix-bin", "nix-store", "nix-config"] {
        assert!(volumes.iter().all(|v| v.name != forbidden), "{forbidden}");
    }
    let agent = &pod.containers[0];
    let env: BTreeMap<_, _> = agent
        .env
        .as_ref()
        .expect("agent env")
        .iter()
        .map(|var| (var.name.as_str(), var.value.as_deref().unwrap()))
        .collect();
    for forbidden in ["NIX_CONF_DIR", "NIX_REMOTE", "NIX_SSL_CERT_FILE", "PATH"] {
        assert!(!env.contains_key(forbidden), "{forbidden}");
    }
    let mounts = agent.volume_mounts.as_ref().expect("agent mounts");
    for forbidden in ["/opt/daimyo/nix", "/nix", "/etc/nix"] {
        assert!(
            mounts.iter().all(|mount| mount.mount_path != forbidden),
            "{forbidden}"
        );
    }
}

#[test]
fn configured_nix_injects_init_container_store_conf_and_env_into_task_and_session_pods() {
    let nix_cfg = crate::NixConfig {
        image: "registry.example/daimyo-nix@sha256:1234567890abcdef".to_owned(),
        substituters: vec![
            "http://ncps.nix-cache.svc.cluster.local:8501".to_owned(),
            "http://attic.nix-cache.svc.cluster.local:8080/aether".to_owned(),
            "https://cache.nixos.org".to_owned(),
        ],
        trusted_public_keys: vec![
            "nix-cache.home.shdr.ch:AAA=".to_owned(),
            "aether:BBB=".to_owned(),
            "cache.nixos.org-1:CCC=".to_owned(),
        ],
        store_size_limit: "20Gi".to_owned(),
    };
    let mut cfg = config();
    cfg.nix = Some(nix_cfg.clone());

    for session in [false, true] {
        let mut launch = spec();
        launch.workspace_readonly_in_sidecar = session;
        let objects = manifest::task_objects(&launch, &cfg);

        // Per-task ConfigMap holds nix.conf alongside bundle.json.
        let cm_data = objects.config_map.data.as_ref().expect("configmap data");
        assert!(cm_data.contains_key("bundle.json"));
        let nix_conf = cm_data
            .get(manifest::NIX_CONFIG_KEY)
            .expect("nix.conf in ConfigMap");
        assert!(nix_conf.contains("experimental-features = nix-command flakes"));
        assert!(nix_conf.contains("sandbox = false"));
        assert!(nix_conf.contains("build-users-group ="));
        assert!(nix_conf.contains(
            "substituters = http://ncps.nix-cache.svc.cluster.local:8501 http://attic.nix-cache.svc.cluster.local:8080/aether https://cache.nixos.org"
        ));
        assert!(nix_conf.contains(
            "trusted-public-keys = nix-cache.home.shdr.ch:AAA= aether:BBB= cache.nixos.org-1:CCC="
        ));

        let pod = objects.pod.spec.expect("pod spec");
        // Pod security context owns the emptyDirs as uid/gid 65534.
        let pod_sc = pod.security_context.as_ref().expect("pod security context");
        assert_eq!(pod_sc.run_as_user, Some(65534));
        assert_eq!(pod_sc.run_as_group, Some(65534));
        assert_eq!(pod_sc.fs_group, Some(65534));

        // install-nix initContainer runs before the native sidecar with restricted securityContext.
        let init = pod.init_containers.as_ref().expect("init containers");
        let install_idx = init
            .iter()
            .position(|c| c.name == manifest::INSTALL_NIX_CONTAINER)
            .expect("install-nix init container");
        let sidecar_idx = init
            .iter()
            .position(|c| c.name == SIDECAR_CONTAINER)
            .expect("sidecar container");
        assert!(
            install_idx < sidecar_idx,
            "install-nix runs before the native sidecar"
        );
        let install = &init[install_idx];
        assert_eq!(install.image.as_deref(), Some(nix_cfg.image.as_str()));
        assert_eq!(
            install.command.as_deref(),
            Some(&["/install-nix".to_owned()][..])
        );
        assert_eq!(install.restart_policy, None);
        let install_sc = install
            .security_context
            .as_ref()
            .expect("install-nix securityContext");
        assert_eq!(install_sc.run_as_non_root, Some(true));
        assert_eq!(install_sc.run_as_user, Some(65534));
        assert_eq!(install_sc.run_as_group, Some(65534));
        assert_eq!(install_sc.read_only_root_filesystem, Some(true));
        assert_eq!(install_sc.allow_privilege_escalation, Some(false));
        let install_mounts = install.volume_mounts.as_ref().expect("install mounts");
        assert!(install_mounts.iter().any(|m| {
            m.name == "nix-bin" && m.mount_path == "/opt/daimyo/nix" && m.read_only == Some(false)
        }));
        assert!(install_mounts.iter().any(|m| {
            m.name == "nix-store" && m.mount_path == "/nix" && m.read_only == Some(false)
        }));

        // Sidecar never mounts /nix (strictly outside /workspace and session journal).
        let sidecar = &init[sidecar_idx];
        let sidecar_mounts = sidecar.volume_mounts.as_ref().expect("sidecar mounts");
        assert!(
            sidecar_mounts
                .iter()
                .all(|m| !matches!(m.name.as_str(), "nix-bin" | "nix-store" | "nix-config")),
            "sidecar must not mount nix volumes (session={session})"
        );

        // Volumes carry the configured sizeLimit and ConfigMap projection.
        let volumes = pod.volumes.as_ref().expect("volumes");
        let store_vol = volumes
            .iter()
            .find(|v| v.name == "nix-store")
            .expect("nix-store volume");
        assert_eq!(
            store_vol
                .empty_dir
                .as_ref()
                .and_then(|e| e.size_limit.as_ref())
                .map(|q| q.0.as_str()),
            Some("20Gi")
        );
        let bin_vol = volumes
            .iter()
            .find(|v| v.name == "nix-bin")
            .expect("nix-bin volume");
        assert!(bin_vol.empty_dir.is_some());
        let conf_vol = volumes
            .iter()
            .find(|v| v.name == "nix-config")
            .expect("nix-config volume");
        let cm_src = conf_vol.config_map.as_ref().expect("configMap source");
        assert_eq!(
            cm_src.name,
            objects.config_map.metadata.name.as_deref().unwrap()
        );
        assert_eq!(
            cm_src.items.as_ref().unwrap()[0].key,
            manifest::NIX_CONFIG_KEY
        );

        // Agent container mounts nix-bin RO, nix-store RW outside /workspace, nix-config RO.
        let agent = &pod.containers[0];
        let agent_mounts = agent.volume_mounts.as_ref().expect("agent mounts");
        assert!(agent_mounts.iter().any(|m| {
            m.name == "nix-bin" && m.mount_path == "/opt/daimyo/nix" && m.read_only == Some(true)
        }));
        assert!(agent_mounts.iter().any(|m| {
            m.name == "nix-store" && m.mount_path == "/nix" && m.read_only == Some(false)
        }));
        assert!(agent_mounts.iter().any(|m| {
            m.name == "nix-config" && m.mount_path == "/etc/nix" && m.read_only == Some(true)
        }));

        // Agent env gets NIX_CONF_DIR, NIX_REMOTE, NIX_SSL_CERT_FILE, and /opt/daimyo/nix/bin on PATH.
        let env: BTreeMap<_, _> = agent
            .env
            .as_ref()
            .expect("agent env")
            .iter()
            .map(|var| (var.name.as_str(), var.value.as_deref().unwrap()))
            .collect();
        assert_eq!(env.get("NIX_CONF_DIR").copied(), Some("/etc/nix"));
        assert_eq!(env.get("NIX_REMOTE").copied(), Some("local"));
        assert_eq!(
            env.get("NIX_SSL_CERT_FILE").copied(),
            Some("/opt/daimyo/nix/etc/ssl/certs/ca-certificates.crt")
        );
        let path = env.get("PATH").copied().expect("PATH set on agent");
        let segments: Vec<&str> = path.split(':').collect();
        assert!(segments.contains(&"/opt/daimyo/nix/bin"), "{path}");
        assert!(segments.contains(&"/usr/local/bin"), "{path}");
        assert!(segments.contains(&"/usr/bin"), "{path}");
        assert!(segments.contains(&"/opt/venv/bin"), "{path}");
        assert!(segments.contains(&"/opt/cargo/bin"), "{path}");
    }
}

#[test]
fn configured_nix_preserves_custom_path_and_omits_empty_substituters() {
    let mut launch = spec();
    launch
        .env
        .insert("PATH".to_owned(), "/custom/bin:/usr/bin".to_owned());
    launch
        .env
        .insert("NIX_CONF_DIR".to_owned(), "/wrong/nix".to_owned());
    let mut cfg = config();
    cfg.nix = Some(crate::NixConfig::new("registry.example/daimyo-nix:main"));

    let objects = manifest::task_objects(&launch, &cfg);
    let nix_conf = &objects.config_map.data.unwrap()[manifest::NIX_CONFIG_KEY];
    assert!(nix_conf.contains("experimental-features = nix-command flakes"));
    assert!(nix_conf.contains("sandbox = false"));
    assert!(nix_conf.contains("build-users-group ="));
    assert!(!nix_conf.contains("substituters ="));
    assert!(!nix_conf.contains("trusted-public-keys ="));

    let pod = objects.pod.spec.unwrap();
    let store_vol = pod
        .volumes
        .unwrap()
        .into_iter()
        .find(|v| v.name == "nix-store")
        .unwrap();
    assert_eq!(
        store_vol.empty_dir.unwrap().size_limit.unwrap().0,
        crate::DEFAULT_NIX_STORE_SIZE_LIMIT
    );
    let agent_env = pod.containers[0].env.as_ref().unwrap();
    let path_vars: Vec<_> = agent_env.iter().filter(|v| v.name == "PATH").collect();
    assert_eq!(path_vars.len(), 1, "no duplicate PATH entries");
    assert_eq!(
        path_vars[0].value.as_deref(),
        Some("/custom/bin:/usr/bin:/opt/daimyo/nix/bin")
    );
    let conf_vars: Vec<_> = agent_env
        .iter()
        .filter(|v| v.name == "NIX_CONF_DIR")
        .collect();
    assert_eq!(conf_vars.len(), 1, "no duplicate NIX_CONF_DIR entries");
    assert_eq!(conf_vars[0].value.as_deref(), Some("/etc/nix"));
}

#[test]
fn init_resources_match_agent_limits_with_sidecar_floor_and_zero_extra_quota() {
    // Large agent: init containers burst to the agent's CPU/memory limits
    // while keeping small requests so pod effective quota does not grow.
    let mut large = spec();
    large.resources.cpu = "4".to_owned();
    large.resources.memory = "8Gi".to_owned();
    large.restore = Some(Url::parse("https://s3.example/ws.tar.zst").unwrap());
    let pod = manifest::task_objects(&large, &config()).pod.spec.unwrap();
    let restore = pod
        .init_containers
        .unwrap()
        .into_iter()
        .find(|c| c.name == "restore-workspace")
        .unwrap();
    let res = restore.resources.unwrap();
    assert_eq!(
        res.requests.as_ref().unwrap()["cpu"],
        Quantity("50m".to_owned())
    );
    assert_eq!(
        res.requests.as_ref().unwrap()["memory"],
        Quantity("64Mi".to_owned())
    );
    assert_eq!(
        res.limits.as_ref().unwrap()["cpu"],
        Quantity("4".to_owned())
    );
    assert_eq!(
        res.limits.as_ref().unwrap()["memory"],
        Quantity("8Gi".to_owned())
    );

    // Tiny agent below sidecar floor (500m / 256Mi): init containers stay floored.
    let mut small = spec();
    small.resources.cpu = "250m".to_owned();
    small.resources.memory = "128Mi".to_owned();
    small.restore = Some(Url::parse("https://s3.example/ws.tar.zst").unwrap());
    let pod = manifest::task_objects(&small, &config()).pod.spec.unwrap();
    let restore = pod
        .init_containers
        .unwrap()
        .into_iter()
        .find(|c| c.name == "restore-workspace")
        .unwrap();
    let res = restore.resources.unwrap();
    assert_eq!(
        res.limits.as_ref().unwrap()["cpu"],
        Quantity("500m".to_owned())
    );
    assert_eq!(
        res.limits.as_ref().unwrap()["memory"],
        Quantity("256Mi".to_owned())
    );
}

#[test]
fn bootstrap_pod_manifest_combines_two_or_more_init_steps_and_sets_fast_probes() {
    // Single step (only files) stays a standalone fetch-inputs container.
    let mut single = spec();
    single.files = Some(json!([{"url": "https://s3.example/a.txt", "path": "a.txt"}]).to_string());
    let single_init = manifest::task_objects(&single, &config())
        .pod
        .spec
        .unwrap()
        .init_containers
        .unwrap();
    assert_eq!(
        single_init
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec![manifest::INPUTS_CONTAINER, SIDECAR_CONTAINER]
    );

    // Journal restore + files collapses into `bootstrap` with spool + workspace.
    let mut combined = single;
    combined.journal_restore = Some(crate::JournalRestore {
        manifest: Url::parse("https://s3.example/journal/manifest.json").unwrap(),
        objects: vec![Url::parse("https://s3.example/journal/1.tar.zst").unwrap()],
    });
    let pod = manifest::task_objects(&combined, &config())
        .pod
        .spec
        .unwrap();
    let init = pod.init_containers.unwrap();
    assert_eq!(
        init.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec![manifest::BOOTSTRAP_CONTAINER, SIDECAR_CONTAINER]
    );
    let boot_cmd = init[0].command.as_ref().unwrap();
    assert!(boot_cmd.windows(2).any(|w| w
        == [
            "--journal-manifest",
            "https://s3.example/journal/manifest.json"
        ]));
    assert!(
        boot_cmd
            .windows(2)
            .any(|w| w == ["--journal-object", "https://s3.example/journal/1.tar.zst"])
    );
    let sidecar = &init[1];
    assert_eq!(
        sidecar.readiness_probe.as_ref().unwrap().period_seconds,
        Some(1)
    );
    assert_eq!(
        sidecar.startup_probe.as_ref().unwrap().period_seconds,
        Some(1)
    );
    assert_eq!(
        sidecar.startup_probe.as_ref().unwrap().failure_threshold,
        Some(30)
    );
    assert_eq!(
        pod.containers[0]
            .readiness_probe
            .as_ref()
            .unwrap()
            .period_seconds,
        Some(1)
    );
}

#[test]
fn workspace_pvc_manifest_renders_claim_volume_and_snapshot_datasource() {
    let mut launch = spec();
    let claim = crate::workspace_pvc_name(&launch.target.workload);
    assert_eq!(claim, format!("ws-{}", TASK.to_lowercase()));
    let snap = crate::workspace_snapshot_name(&launch.target.workload, "cold-1");
    assert_eq!(snap, format!("ws-{}-cold-1", TASK.to_lowercase()));

    launch.workspace = crate::WorkspaceVolume::Pvc {
        claim_name: claim.clone(),
        from_snapshot: Some(snap.clone()),
        storage_class: "ceph-rbd".to_owned(),
        size: "20Gi".to_owned(),
    };
    let pod = manifest::task_objects(&launch, &config()).pod.spec.unwrap();
    let vol = pod
        .volumes
        .unwrap()
        .into_iter()
        .find(|v| v.name == "workspace")
        .expect("workspace volume");
    assert!(vol.empty_dir.is_none());
    let pvc_src = vol.persistent_volume_claim.expect("PVC volume source");
    assert_eq!(pvc_src.claim_name, claim);
    assert_eq!(pvc_src.read_only, Some(false));

    let pvc = manifest::workspace_pvc(
        "seven30-tasks",
        &launch.target,
        &claim,
        "ceph-rbd",
        "20Gi",
        Some(&snap),
    );
    assert_eq!(pvc.metadata.name.as_deref(), Some(claim.as_str()));
    assert_eq!(pvc.metadata.labels.as_ref().unwrap()[LABEL_TASK], TASK);
    let pvc_spec = pvc.spec.unwrap();
    assert_eq!(pvc_spec.storage_class_name.as_deref(), Some("ceph-rbd"));
    assert_eq!(
        pvc_spec.access_modes.as_deref(),
        Some(&["ReadWriteOnce".to_owned()][..])
    );
    let ds = pvc_spec.data_source.expect("snapshot dataSource");
    assert_eq!(ds.api_group.as_deref(), Some("snapshot.storage.k8s.io"));
    assert_eq!(ds.kind, "VolumeSnapshot");
    assert_eq!(ds.name, snap);
    assert_eq!(
        pvc_spec.resources.unwrap().requests.unwrap()["storage"],
        Quantity("20Gi".to_owned())
    );

    let vs = manifest::workspace_snapshot(
        "seven30-tasks",
        &launch.target,
        &claim,
        &snap,
        "ceph-rbd-snapshot",
    );
    let vs_json = serde_json::to_value(&vs).unwrap();
    assert_eq!(vs_json["apiVersion"], "snapshot.storage.k8s.io/v1");
    assert_eq!(vs_json["kind"], "VolumeSnapshot");
    assert_eq!(vs_json["metadata"]["name"], snap);
    assert_eq!(vs_json["metadata"]["labels"][LABEL_TASK], TASK);
    assert_eq!(
        vs_json["spec"]["source"]["persistentVolumeClaimName"],
        claim
    );
    assert_eq!(
        vs_json["spec"]["volumeSnapshotClassName"],
        "ceph-rbd-snapshot"
    );
}

#[test]
fn launch_spec_cache_affinity_serde_is_backward_compatible() {
    let original = spec();
    let mut encoded = serde_json::to_value(&original).unwrap();
    assert!(
        encoded.get("cache_affinity").is_none(),
        "None cache_affinity must be omitted for original sessions/tasks"
    );
    let decoded: LaunchSpec = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(decoded.cache_affinity, None);

    encoded["cache_affinity"] = json!("01JROOTSESSION000000000000");
    let with_affinity: LaunchSpec = serde_json::from_value(encoded).unwrap();
    assert_eq!(
        with_affinity.cache_affinity.as_deref(),
        Some("01JROOTSESSION000000000000")
    );
    let reencoded = serde_json::to_value(&with_affinity).unwrap();
    assert_eq!(reencoded["cache_affinity"], "01JROOTSESSION000000000000");
}

#[test]
fn verified_inputs_are_read_only_for_workload_across_pod_kata_sessions_and_commands() {
    for (runtime_class, expected_rc) in
        [("", Some(String::new())), ("kata", Some("kata".to_owned()))]
    {
        let mut cfg = config();
        cfg.runtime_class = runtime_class.to_owned();
        // 1. Standalone task with fileSet slot (`readonly_input_slots = ["asgn-1/design"]`)
        //    plus a legacy keyed input alongside it: `/workspace/inputs/asgn-1/design`
        //    is mounted RO on `agent`, while `/workspace/inputs` itself stays on
        //    the persistent `workspace` volume (never masked!).
        let mut task_spec = spec();
        task_spec.readonly_input_slots = vec!["asgn-1/design".to_owned()];
        task_spec.files = Some(
            json!({
                "files": [{
                    "url": "https://s3.example/blob",
                    "path": "asgn-1/design/spec.md",
                    "sha256": "0".repeat(64),
                    "size": 12,
                    "slot": "asgn-1/design",
                    "entryPath": "spec.md",
                    "media": "text/markdown"
                }, {
                    "url": "https://s3.example/notes",
                    "path": "notes.txt"
                }],
                "verifiedSlots": [{
                    "slot": "asgn-1/design",
                    "indexDigest": "a".repeat(64),
                    "expectedCount": 1
                }]
            })
            .to_string(),
        );
        let task_pod = manifest::task_objects(&task_spec, &cfg).pod;
        let pod_spec = task_pod.spec.as_ref().unwrap();
        assert_eq!(pod_spec.runtime_class_name, expected_rc);
        let agent = pod_spec
            .containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .unwrap();
        let agent_mounts = agent.volume_mounts.as_ref().unwrap();
        assert!(
            agent_mounts.iter().any(|m| m.name == "inputs-fs-0"
                && m.mount_path == "/workspace/inputs/asgn-1/design"
                && m.read_only == Some(true)),
            "{runtime_class:?} task agent must mount /workspace/inputs/asgn-1/design read-only"
        );
        assert!(
            !agent_mounts
                .iter()
                .any(|m| m.mount_path == "/workspace/inputs"),
            "{runtime_class:?} task agent must NOT mask /workspace/inputs itself"
        );
        let fetch = pod_spec
            .init_containers
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.name == manifest::INPUTS_CONTAINER)
            .unwrap();
        let fetch_mounts = fetch.volume_mounts.as_ref().unwrap();
        assert!(
            fetch_mounts.iter().any(|m| m.name == "workspace"
                && m.mount_path == "/workspace"
                && m.read_only == Some(false)),
            "{runtime_class:?} fetch-inputs must mount workspace RW so alongside keyed inputs persist"
        );
        assert!(
            fetch_mounts.iter().any(|m| m.name == "inputs-fs-0"
                && m.mount_path == "/workspace/inputs/asgn-1/design"
                && m.read_only == Some(false)),
            "{runtime_class:?} fetch-inputs must mount /workspace/inputs/asgn-1/design read-write"
        );

        // 2. Session pod with restore + fileSet slot: `bootstrap` mounts BOTH
        //    `workspace` RW (restoring prior keyed inputs like brief.txt and
        //    persisting alongside keyed inputs) AND `inputs-fs-0` RW at the slot;
        //    `agent` mounts `inputs-fs-0` RO at the slot without masking
        //    `/workspace/inputs`; `daimyo-sidecar` mounts only `workspace` so
        //    snapshots persist keyed inputs and exclude ephemeral fileSet slots.
        let mut session_spec = spec();
        session_spec.workspace_readonly_in_sidecar = true;
        session_spec.restore = Some(Url::parse("https://s3.example/ws.tar.zst").unwrap());
        session_spec.readonly_input_slots = vec!["asgn-1/design".to_owned()];
        session_spec.files = task_spec.files.clone();
        let session_pod = manifest::task_objects(&session_spec, &cfg).pod;
        let s_spec = session_pod.spec.as_ref().unwrap();
        assert_eq!(s_spec.runtime_class_name, expected_rc);
        let s_agent = s_spec
            .containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .unwrap();
        let s_agent_mounts = s_agent.volume_mounts.as_ref().unwrap();
        assert!(
            s_agent_mounts.iter().any(|m| m.name == "inputs-fs-0"
                && m.mount_path == "/workspace/inputs/asgn-1/design"
                && m.read_only == Some(true)),
            "{runtime_class:?} session agent must mount slot read-only"
        );
        assert!(
            !s_agent_mounts
                .iter()
                .any(|m| m.mount_path == "/workspace/inputs"),
            "{runtime_class:?} session agent must NOT mask /workspace/inputs (preserves prior keyed files)"
        );
        let boot = s_spec
            .init_containers
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.name == manifest::BOOTSTRAP_CONTAINER)
            .unwrap();
        let boot_mounts = boot.volume_mounts.as_ref().unwrap();
        assert!(boot_mounts.iter().any(|m| m.name == "workspace"
            && m.mount_path == "/workspace"
            && m.read_only == Some(false)));
        assert!(boot_mounts.iter().any(|m| m.name == "inputs-fs-0"
            && m.mount_path == "/workspace/inputs/asgn-1/design"
            && m.read_only == Some(false)));
        let sidecar = s_spec
            .init_containers
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.name == SIDECAR_CONTAINER)
            .unwrap();
        assert!(
            !sidecar
                .volume_mounts
                .as_ref()
                .unwrap()
                .iter()
                .any(|m| m.name.starts_with("inputs-fs-")),
            "{runtime_class:?} session sidecar must snapshot only workspace, never ephemeral fileSet slots"
        );

        // 3. Command task with fileSet slot mounts `/workspace/inputs/<slot>` RO on agent.
        let cmd = daimyo_types::command_task::CommandTaskSpec {
            class: "default".to_owned(),
            image: "registry.example/tool@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
            command: vec!["/bin/sh".to_owned(), "-c".to_owned(), "ls /workspace/inputs".to_owned()],
            input: json!({}),
            result_path: "/workspace/output/result.json".to_owned(),
            resources: daimyo_types::crd::Resources::default(),
            effective_deadline_secs: 60,
            env: std::collections::BTreeMap::new(),
            grants: Vec::new(),
            principal_groups: Vec::new(),
        };
        let cmd_pod = manifest::command_task_objects(&task_spec, &cmd, &cfg).pod;
        let c_spec = cmd_pod.spec.as_ref().unwrap();
        assert_eq!(c_spec.runtime_class_name, expected_rc);
        let c_agent = c_spec
            .containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .unwrap();
        assert!(
            c_agent
                .volume_mounts
                .as_ref()
                .unwrap()
                .iter()
                .any(|m| m.name == "inputs-fs-0"
                    && m.mount_path == "/workspace/inputs/asgn-1/design"
                    && m.read_only == Some(true)),
            "{runtime_class:?} command task agent must mount /workspace/inputs/asgn-1/design read-only"
        );
    }
}
