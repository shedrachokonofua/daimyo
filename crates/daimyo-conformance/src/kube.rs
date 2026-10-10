//! Runs the agent image in Kubernetes: one pod with a fake-sidecar container.
//!
//! The pod carries the agent container (the image under test) and a sidecar
//! container running the fake sidecar, so `127.0.0.1:15001/15003` are the
//! contract ports (§13.3). The kit reaches the agent through a local TCP
//! listener backed by port-forward sessions, and execs via `pods/exec`.

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, Container, ContainerPort, EnvVar, HTTPGetAction, LocalObjectReference,
    Pod, PodSecurityContext, PodSpec, Probe, ResourceRequirements, SeccompProfile, SecurityContext,
    Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::{AttachParams, DeleteParams, PostParams};
use kube::{Api, Client, ResourceExt};
use url::Url;

use crate::canary::Canary;
use crate::error::{Error, Result};
use crate::runtime::{
    AgentInstance, AgentRuntime, ExecOutput, Mount, RunningAgent, SidecarEndpoints,
};

/// The agent container's name.
pub const AGENT_CONTAINER: &str = "agent";
/// The fake-sidecar container's name.
pub const SIDECAR_CONTAINER: &str = "fake-sidecar";
/// Env var carrying the fake model's canary into the sidecar container.
pub const FAKE_MODEL_TOKEN_ENV: &str = "DAIMYO_FAKE_MODEL_TOKEN";
/// Env var carrying the fake API's canary into the sidecar container.
pub const FAKE_API_TOKEN_ENV: &str = "DAIMYO_FAKE_API_TOKEN";

/// The registry repository of the daimyo-sidecar image.
pub const SIDECAR_IMAGE_REPOSITORY: &str = "registry.gitlab.home.shdr.ch/so/daimyo/daimyo-sidecar";

/// The daimyo-sidecar tag this build pairs with: the commit it was built from
/// (`DAIMYO_GIT_SHA` at compile time, as the image pipeline sets it), else
/// the crate version.
pub const SIDECAR_IMAGE_TAG: &str = match option_env!("DAIMYO_GIT_SHA") {
    Some(sha) if !sha.is_empty() => sha,
    _ => env!("CARGO_PKG_VERSION"),
};

/// The daimyo-sidecar image matching this build.
pub fn default_sidecar_image() -> String {
    format!("{SIDECAR_IMAGE_REPOSITORY}:{SIDECAR_IMAGE_TAG}")
}

/// How [`KubernetesRuntime`] places the conformance pod.
#[derive(Clone, Debug)]
pub struct KubeConformanceConfig {
    /// Namespace the pod and its ConfigMaps land in.
    pub namespace: String,
    /// `runtimeClassName` for the pod.
    pub runtime_class: String,
    /// `imagePullSecrets` for private registries.
    pub image_pull_secrets: Vec<String>,
    /// Image running the fake sidecar (the kit's fake services as a server).
    pub fake_sidecar_image: String,
    /// Agent container port the kit forwards to.
    pub agent_port: u16,
    /// Model port the sidecar serves in the pod.
    pub model_port: u16,
    /// Daimyo API port the sidecar serves in the pod.
    pub api_port: u16,
    /// Service account name; empty (`""`) for none.
    pub service_account: String,
}

impl Default for KubeConformanceConfig {
    /// `kata` runtime class, the §13.3 sidecar ports and the daimyo-sidecar
    /// image matching this build.
    fn default() -> Self {
        Self {
            namespace: "daimyo-conformance".to_owned(),
            runtime_class: "kata".to_owned(),
            image_pull_secrets: Vec::new(),
            fake_sidecar_image: default_sidecar_image(),
            agent_port: daimyo_types::contract::ports::AGENT,
            model_port: daimyo_types::contract::ports::MODEL,
            api_port: daimyo_types::contract::ports::API,
            service_account: String::new(),
        }
    }
}

impl KubeConformanceConfig {
    /// Rejects a config the pod cannot start from: an empty sidecar image or
    /// namespace.
    pub fn validate(&self) -> Result<()> {
        if self.fake_sidecar_image.trim().is_empty() {
            return Err(Error::Runtime(
                "the kubernetes runtime needs a sidecar image (--sidecar-image)".to_owned(),
            ));
        }
        if self.namespace.trim().is_empty() {
            return Err(Error::Runtime(
                "the kubernetes runtime needs a namespace".to_owned(),
            ));
        }
        Ok(())
    }
}

/// One file mounted from a ConfigMap into the agent container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KubeMount {
    /// ConfigMap (and volume) name holding the file.
    pub volume: String,
    /// ConfigMap key holding the file's contents.
    pub key: String,
    /// Absolute path inside the agent container.
    pub path: String,
}

/// Runs the agent image as a pod with a fake-sidecar container.
pub struct KubernetesRuntime {
    client: Client,
    cfg: KubeConformanceConfig,
    canary: std::sync::Mutex<Option<Canary>>,
}

impl KubernetesRuntime {
    /// Runs conformance pods with `client` placed by `cfg`.
    pub fn new(client: Client, cfg: KubeConformanceConfig) -> Self {
        Self {
            client,
            cfg,
            canary: std::sync::Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl AgentRuntime for KubernetesRuntime {
    /// Stores the canary for the sidecar container and reports the in-pod
    /// contract endpoints at `127.0.0.1`.
    async fn prepare(&self, canary: Canary) -> Result<SidecarEndpoints> {
        *self.canary.lock().expect("kube locks are clean") = Some(canary);
        Ok(SidecarEndpoints {
            host: "127.0.0.1".to_owned(),
            model_port: self.cfg.model_port,
            api_port: self.cfg.api_port,
        })
    }

    /// Kubernetes can exec, so the secret checks run.
    fn supports_exec(&self) -> bool {
        true
    }

    /// Materializes each mount as a ConfigMap, creates the pod, and forwards
    /// the agent port to a loopback URL.
    async fn start(
        &self,
        image: &str,
        env: BTreeMap<String, String>,
        mounts: Vec<Mount>,
    ) -> Result<RunningAgent> {
        let name = format!(
            "daimyo-conformance-{}",
            ulid::Ulid::generate().to_string().to_lowercase()
        );
        let canary = self
            .canary
            .lock()
            .expect("kube locks are clean")
            .clone()
            .ok_or_else(|| {
                Error::Runtime("KubernetesRuntime::prepare was not called first".to_owned())
            })?;
        self.cfg.validate()?;
        let (kube_mounts, config_maps) = self.materialize_mounts(&name, &mounts)?;
        let owned: Vec<String> = config_maps
            .iter()
            .map(|config_map| config_map.name_any())
            .collect();
        let started = async {
            let cms: Api<ConfigMap> = Api::namespaced(self.client.clone(), &self.cfg.namespace);
            for config_map in &config_maps {
                cms.create(&PostParams::default(), config_map)
                    .await
                    .map_err(Error::Kubernetes)?;
            }
            let pods: Api<Pod> = Api::namespaced(self.client.clone(), &self.cfg.namespace);
            let pod = pod_manifest(image, &env, &self.cfg, &name, &canary, &kube_mounts);
            pods.create(&PostParams::default(), &pod)
                .await
                .map_err(Error::Kubernetes)?;
            port_forward(
                self.client.clone(),
                &self.cfg.namespace,
                &name,
                self.cfg.agent_port,
            )
            .await
        }
        .await;
        let (base_url, forward) = match started {
            Ok(started) => started,
            Err(error) => {
                // Whatever was created before the failure must not leak.
                if let Err(cleanup) =
                    delete_all(&self.client, &self.cfg.namespace, &name, &owned).await
                {
                    tracing::warn!(%cleanup, pod = %name, "the failed conformance pod was not cleaned up");
                }
                return Err(error);
            }
        };
        Ok(RunningAgent::new(
            base_url,
            Arc::new(KubeInstance {
                client: self.client.clone(),
                namespace: self.cfg.namespace.clone(),
                name,
                config_maps: owned,
                forward,
            }),
        ))
    }
}

impl KubernetesRuntime {
    /// Reads each mounted file into a ConfigMap.
    fn materialize_mounts(
        &self,
        pod: &str,
        mounts: &[Mount],
    ) -> Result<(Vec<KubeMount>, Vec<ConfigMap>)> {
        let mut kube_mounts = Vec::with_capacity(mounts.len());
        let mut config_maps = Vec::with_capacity(mounts.len());
        for (index, mount) in mounts.iter().enumerate() {
            let bytes = std::fs::read(&mount.host_path)?;
            let contents = String::from_utf8(bytes).map_err(|error| {
                Error::Runtime(format!("mount {} is not UTF-8: {error}", mount.host_path))
            })?;
            let key = mount
                .container_path
                .rsplit('/')
                .next()
                .filter(|key| !key.is_empty())
                .ok_or_else(|| {
                    Error::Runtime(format!("mount {} has no file name", mount.container_path))
                })?
                .to_owned();
            let volume = format!("{pod}-m{index}");
            config_maps.push(ConfigMap {
                metadata: ObjectMeta {
                    name: Some(volume.clone()),
                    namespace: Some(self.cfg.namespace.clone()),
                    labels: Some(BTreeMap::from([(
                        "app".to_owned(),
                        "daimyo-conformance".to_owned(),
                    )])),
                    ..ObjectMeta::default()
                },
                data: Some(BTreeMap::from([(key.clone(), contents)])),
                ..ConfigMap::default()
            });
            kube_mounts.push(KubeMount {
                volume,
                key,
                path: mount.container_path.clone(),
            });
        }
        Ok((kube_mounts, config_maps))
    }
}

/// Builds the conformance pod: the agent container under test plus the
/// fake-sidecar container. Pure, so the snapshot test pins it.
///
/// The canary tokens land only in the sidecar container's environment; the
/// agent container receives no secret.
pub fn pod_manifest(
    image: &str,
    env: &BTreeMap<String, String>,
    cfg: &KubeConformanceConfig,
    name: &str,
    canary: &Canary,
    mounts: &[KubeMount],
) -> Pod {
    let labels = BTreeMap::from([("app".to_owned(), "daimyo-conformance".to_owned())]);
    let pull_secrets = if cfg.image_pull_secrets.is_empty() {
        None
    } else {
        Some(
            cfg.image_pull_secrets
                .iter()
                .map(|secret| LocalObjectReference {
                    name: secret.clone(),
                })
                .collect(),
        )
    };
    let volumes: Vec<Volume> = mounts
        .iter()
        .map(|mount| Volume {
            name: mount.volume.clone(),
            config_map: Some(k8s_openapi::api::core::v1::ConfigMapVolumeSource {
                name: mount.volume.clone(),
                items: Some(vec![k8s_openapi::api::core::v1::KeyToPath {
                    key: mount.key.clone(),
                    path: mount.key.clone(),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        })
        .collect();
    let agent_mounts: Vec<VolumeMount> = mounts
        .iter()
        .map(|mount| VolumeMount {
            name: mount.volume.clone(),
            mount_path: mount.path.clone(),
            sub_path: Some(mount.key.clone()),
            read_only: Some(true),
            ..Default::default()
        })
        .collect();
    let agent_env: Vec<EnvVar> = env
        .iter()
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: Some(value.clone()),
            ..Default::default()
        })
        .collect();
    let [model_token, api_token] = canary.tokens();
    let sidecar_env = vec![
        EnvVar {
            name: FAKE_MODEL_TOKEN_ENV.to_owned(),
            value: Some(model_token.to_owned()),
            ..Default::default()
        },
        EnvVar {
            name: FAKE_API_TOKEN_ENV.to_owned(),
            value: Some(api_token.to_owned()),
            ..Default::default()
        },
    ];
    Pod {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some(cfg.namespace.clone()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
            runtime_class_name: Some(cfg.runtime_class.clone()),
            restart_policy: Some("Never".to_owned()),
            automount_service_account_token: Some(false),
            service_account_name: Some(cfg.service_account.clone()),
            image_pull_secrets: pull_secrets,
            security_context: Some(PodSecurityContext {
                run_as_user: Some(65534),
                run_as_group: Some(65534),
                run_as_non_root: Some(true),
                fs_group: Some(65534),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            containers: vec![
                Container {
                    name: AGENT_CONTAINER.to_owned(),
                    image: Some(image.to_owned()),
                    image_pull_policy: Some("IfNotPresent".to_owned()),
                    env: Some(agent_env),
                    volume_mounts: Some(agent_mounts),
                    ports: Some(vec![ContainerPort {
                        container_port: i32::from(cfg.agent_port),
                        protocol: Some("TCP".to_owned()),
                        ..Default::default()
                    }]),
                    readiness_probe: Some(http_probe("/readyz", cfg.agent_port)),
                    security_context: Some(restricted()),
                    ..Default::default()
                },
                Container {
                    name: SIDECAR_CONTAINER.to_owned(),
                    image: Some(cfg.fake_sidecar_image.clone()),
                    image_pull_policy: Some("IfNotPresent".to_owned()),
                    env: Some(sidecar_env),
                    ports: Some(vec![
                        ContainerPort {
                            container_port: i32::from(cfg.model_port),
                            protocol: Some("TCP".to_owned()),
                            ..Default::default()
                        },
                        ContainerPort {
                            container_port: i32::from(cfg.api_port),
                            protocol: Some("TCP".to_owned()),
                            ..Default::default()
                        },
                    ]),
                    resources: Some(small_resources()),
                    security_context: Some(restricted()),
                    ..Default::default()
                },
            ],
            volumes: Some(volumes),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

/// An HTTP readiness probe.
fn http_probe(path: &str, port: u16) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some(path.to_owned()),
            port: IntOrString::Int(i32::from(port)),
            scheme: Some("HTTP".to_owned()),
            ..Default::default()
        }),
        period_seconds: Some(2),
        timeout_seconds: Some(1),
        failure_threshold: Some(3),
        ..Default::default()
    }
}

/// The restricted profile: no root, no escalation, no capabilities.
fn restricted() -> SecurityContext {
    SecurityContext {
        allow_privilege_escalation: Some(false),
        capabilities: Some(Capabilities {
            drop: Some(vec!["ALL".to_owned()]),
            ..Default::default()
        }),
        privileged: Some(false),
        read_only_root_filesystem: Some(true),
        run_as_user: Some(65534),
        run_as_group: Some(65534),
        run_as_non_root: Some(true),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Small requests and limits for the fake sidecar.
fn small_resources() -> ResourceRequirements {
    let quantities = BTreeMap::from([
        ("cpu".to_owned(), Quantity("50m".to_owned())),
        ("memory".to_owned(), Quantity("64Mi".to_owned())),
    ]);
    ResourceRequirements {
        requests: Some(quantities.clone()),
        limits: Some(quantities),
        ..Default::default()
    }
}

/// Forwards the pod's agent port to a loopback URL: each accepted TCP
/// connection opens its own port-forward session and is spliced onto it.
async fn port_forward(
    client: Client,
    namespace: &str,
    pod: &str,
    port: u16,
) -> Result<(Url, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let local = listener.local_addr()?.port();
    let pods: Api<Pod> = Api::namespaced(client, namespace);
    let pod = pod.to_owned();
    let forward = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let pods = pods.clone();
            let pod = pod.clone();
            tokio::spawn(async move {
                let Ok(mut pf) = pods.portforward(&pod, &[port]).await else {
                    return;
                };
                let Some(mut stream) = pf.take_stream(port) else {
                    return;
                };
                tokio::io::copy_bidirectional(&mut socket, &mut stream)
                    .await
                    .ok();
            });
        }
    });
    format!("http://127.0.0.1:{local}")
        .parse::<Url>()
        .map(|url| (url, forward))
        .map_err(|error| Error::Runtime(format!("port-forward URL: {error}")))
}

/// The [`KubernetesRuntime`] instance: `pods/exec` in the agent container and
/// deletion of the pod plus its ConfigMaps.
struct KubeInstance {
    client: Client,
    namespace: String,
    name: String,
    config_maps: Vec<String>,
    forward: tokio::task::JoinHandle<()>,
}

#[async_trait::async_trait]
impl AgentInstance for KubeInstance {
    async fn exec(&self, cmd: &[&str]) -> Result<ExecOutput> {
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &self.namespace);
        let params = AttachParams {
            container: Some(AGENT_CONTAINER.to_owned()),
            stdin: false,
            stdout: true,
            stderr: true,
            tty: false,
            ..AttachParams::default()
        };
        let command: Vec<String> = cmd.iter().map(ToString::to_string).collect();
        let mut attached = pods.exec(&self.name, command, &params).await?;
        let mut stdout = attached.stdout();
        let mut stderr = attached.stderr();
        let status = attached.take_status();
        let (stdout_bytes, stderr_bytes) = tokio::join!(
            async {
                let mut bytes = Vec::new();
                if let Some(reader) = stdout.as_mut() {
                    use tokio::io::AsyncReadExt as _;
                    reader.read_to_end(&mut bytes).await.ok();
                }
                bytes
            },
            async {
                let mut bytes = Vec::new();
                if let Some(reader) = stderr.as_mut() {
                    use tokio::io::AsyncReadExt as _;
                    reader.read_to_end(&mut bytes).await.ok();
                }
                bytes
            },
        );
        let exit_code = match status {
            Some(status) => exit_code_of(status.await),
            None => None,
        }
        .unwrap_or(-1);
        Ok(ExecOutput {
            stdout: String::from_utf8_lossy(&stdout_bytes).into_owned(),
            stderr: String::from_utf8_lossy(&stderr_bytes).into_owned(),
            exit_code,
        })
    }

    async fn stop(&self) -> Result<()> {
        self.forward.abort();
        delete_all(&self.client, &self.namespace, &self.name, &self.config_maps).await
    }
}

/// Deletes the pod `name` and its `config_maps`, attempting every deletion
/// even when one fails; the first failure is the result.
async fn delete_all(
    client: &Client,
    namespace: &str,
    name: &str,
    config_maps: &[String],
) -> Result<()> {
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let mut outcome = delete_ignore_missing(&pods, name).await;
    let cms: Api<ConfigMap> = Api::namespaced(client.clone(), namespace);
    for config_map in config_maps {
        let deleted = delete_ignore_missing(&cms, config_map).await;
        if outcome.is_ok() {
            outcome = deleted;
        }
    }
    outcome
}

/// Deletes `name`, treating "not found" as success so stop is idempotent.
async fn delete_ignore_missing<K>(api: &Api<K>, name: &str) -> Result<()>
where
    K: Clone + kube::Resource + serde::de::DeserializeOwned + std::fmt::Debug,
{
    match api.delete(name, &DeleteParams::default()).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(status)) if status.is_not_found() => Ok(()),
        Err(error) => Err(Error::Kubernetes(error)),
    }
}

/// The exit code the exec status channel carries: success is 0, a failure is
/// the `ExitCode` cause's message.
fn exit_code_of(
    status: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Status>,
) -> Option<i32> {
    let status = status?;
    if status.status.as_deref() == Some("Success") {
        return Some(0);
    }
    status.details?.causes?.iter().find_map(|cause| {
        (cause.reason.as_deref() == Some("ExitCode"))
            .then(|| cause.message.as_deref().unwrap_or("").parse().ok())
            .flatten()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_config_names_the_matching_sidecar_image() {
        let cfg = KubeConformanceConfig::default();
        assert_eq!(
            cfg.fake_sidecar_image,
            format!("{SIDECAR_IMAGE_REPOSITORY}:{SIDECAR_IMAGE_TAG}")
        );
        assert!(!SIDECAR_IMAGE_TAG.is_empty());
        cfg.validate().expect("the default config is valid");
    }

    #[test]
    fn an_empty_sidecar_image_fails_validation() {
        let cfg = KubeConformanceConfig {
            fake_sidecar_image: " ".to_owned(),
            ..KubeConformanceConfig::default()
        };
        let error = cfg.validate().expect_err("an empty image is rejected");
        assert!(error.to_string().contains("--sidecar-image"), "{error}");
    }

    /// A fake API server: ConfigMap creation succeeds, pod creation is
    /// rejected, and every DELETE path is recorded.
    async fn rejecting_api() -> (Client, Arc<parking_lot::Mutex<Vec<String>>>) {
        use axum::http::{StatusCode, Uri};
        let deleted = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let status = |code: u16, reason: &str| {
            serde_json::json!({
                "kind": "Status", "apiVersion": "v1", "metadata": {},
                "status": "Failure", "message": reason, "reason": reason, "code": code,
            })
        };
        let app = axum::Router::new()
            .route(
                "/api/v1/namespaces/{ns}/configmaps",
                axum::routing::post(|body: axum::Json<serde_json::Value>| async move {
                    (StatusCode::CREATED, body)
                }),
            )
            .route(
                "/api/v1/namespaces/{ns}/pods",
                axum::routing::post(move || async move {
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        axum::Json(status(422, "Invalid")),
                    )
                }),
            )
            .fallback({
                let deleted = deleted.clone();
                move |method: axum::http::Method, uri: Uri| {
                    let deleted = deleted.clone();
                    async move {
                        if method == axum::http::Method::DELETE {
                            deleted.lock().push(uri.path().to_owned());
                        }
                        (StatusCode::NOT_FOUND, axum::Json(status(404, "NotFound")))
                    }
                }
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the fake API binds");
        let address = listener.local_addr().expect("local address");
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        let config = kube::Config::new(
            format!("http://{address}")
                .parse()
                .expect("the fake API URL parses"),
        );
        (
            Client::try_from(config).expect("the kube client builds"),
            deleted,
        )
    }

    #[tokio::test]
    async fn a_rejected_pod_leaves_no_config_map_behind() {
        let (client, deleted) = rejecting_api().await;
        let runtime = KubernetesRuntime::new(client, KubeConformanceConfig::default());
        runtime
            .prepare(Canary::generate())
            .await
            .expect("prepare succeeds");
        let file = std::env::temp_dir().join(format!("kube-leak-{}.json", ulid::Ulid::generate()));
        std::fs::write(&file, "{}").expect("the mount file is written");
        let mounts = vec![Mount {
            host_path: file.display().to_string(),
            container_path: "/run/config/bundle.json".to_owned(),
            read_only: true,
        }];
        let result = runtime.start("agent:latest", BTreeMap::new(), mounts).await;
        std::fs::remove_file(&file).ok();
        assert!(result.is_err(), "the pod was rejected");
        let deleted = deleted.lock().clone();
        assert!(
            deleted
                .iter()
                .any(|path| path.contains("/configmaps/daimyo-conformance-")),
            "the ConfigMap was deleted: {deleted:?}"
        );
    }

    fn test_config() -> KubeConformanceConfig {
        KubeConformanceConfig {
            namespace: "seven30-tasks".to_owned(),
            image_pull_secrets: vec!["gitlab-registry".to_owned()],
            fake_sidecar_image: "registry.example/daimyo/fake-sidecar:latest".to_owned(),
            ..KubeConformanceConfig::default()
        }
    }

    fn test_env() -> BTreeMap<String, String> {
        BTreeMap::from([
            (
                "DAIMYO_TASK_ID".to_owned(),
                "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
            ),
            (
                "DAIMYO_MODEL_BASE_URL".to_owned(),
                "http://127.0.0.1:15001/v1".to_owned(),
            ),
        ])
    }

    #[test]
    fn the_conformance_pod_matches_the_spec() {
        let canary = Canary::from_tokens("snapshot-model-canary", "snapshot-api-canary");
        let pod = pod_manifest(
            "registry.example/seven30/echo@sha256:0123456789abcdef",
            &test_env(),
            &test_config(),
            "daimyo-conformance-01j9z8",
            &canary,
            &[KubeMount {
                volume: "daimyo-conformance-01j9z8-m0".to_owned(),
                key: "bundle.json".to_owned(),
                path: "/run/config/bundle.json".to_owned(),
            }],
        );
        insta::assert_yaml_snapshot!("conformance-pod", serde_json::to_value(&pod).unwrap());
    }

    #[test]
    fn canaries_stay_out_of_the_agent_container() {
        let canary = Canary::from_tokens("model-canary", "api-canary");
        let pod = pod_manifest(
            "registry.example/seven30/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-01j9z8",
            &canary,
            &[],
        );
        let spec = pod.spec.as_ref().unwrap();
        assert_eq!(spec.runtime_class_name.as_deref(), Some("kata"));
        assert_eq!(spec.restart_policy.as_deref(), Some("Never"));
        assert_eq!(spec.automount_service_account_token, Some(false));
        assert_eq!(spec.image_pull_secrets.as_ref().unwrap().len(), 1);
        assert_eq!(
            spec.image_pull_secrets.as_ref().unwrap()[0].name,
            "gitlab-registry"
        );

        let agent_only = serde_json::to_value(&spec.containers[0]).unwrap();
        assert!(
            !agent_only.to_string().contains("model-canary"),
            "the model canary leaked into the agent container"
        );
        assert!(
            !agent_only.to_string().contains("api-canary"),
            "the api canary leaked into the agent container"
        );
        let agent = &spec.containers[0];
        assert_eq!(agent.name, AGENT_CONTAINER);
        assert!(
            agent
                .env
                .as_ref()
                .unwrap()
                .iter()
                .all(|var| var.value_from.is_none()),
            "the agent environment must not reference secrets"
        );
        let sidecar = &spec.containers[1];
        assert_eq!(sidecar.name, SIDECAR_CONTAINER);
        let sidecar_env: BTreeMap<&str, &str> = sidecar
            .env
            .as_ref()
            .unwrap()
            .iter()
            .map(|var| (var.name.as_str(), var.value.as_deref().unwrap_or("")))
            .collect();
        assert_eq!(sidecar_env[FAKE_MODEL_TOKEN_ENV], "model-canary");
        assert_eq!(sidecar_env[FAKE_API_TOKEN_ENV], "api-canary");
    }

    #[test]
    fn config_maps_mount_as_read_only_files() {
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-x",
            &Canary::generate(),
            &[KubeMount {
                volume: "daimyo-conformance-x-m0".to_owned(),
                key: "bundle.json".to_owned(),
                path: "/run/config/bundle.json".to_owned(),
            }],
        );
        let spec = pod.spec.as_ref().unwrap();
        let agent = &spec.containers[0];
        let mount = &agent.volume_mounts.as_ref().unwrap()[0];
        assert_eq!(mount.mount_path, "/run/config/bundle.json");
        assert_eq!(mount.sub_path.as_deref(), Some("bundle.json"));
        assert_eq!(mount.read_only, Some(true));
        let volume = &spec.volumes.as_ref().unwrap()[0];
        assert_eq!(volume.name, "daimyo-conformance-x-m0");
    }
}
