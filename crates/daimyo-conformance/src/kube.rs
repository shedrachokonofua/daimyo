//! Runs the agent image in Kubernetes: one pod with a fake-sidecar container.
//!
//! The pod carries the agent container (the image under test) and a native
//! sidecar running `daimyo-sidecar conformance`: the real proxy on the
//! contract ports `127.0.0.1:15001/15003` (§13.3) in front of in-pod fake
//! upstreams, with the run's canaries as its in-memory grants. No grants
//! file or Secret exists; the canaries sit only in the sidecar container's
//! environment, so they can reach the agent only through the sidecar.
//!
//! The kit execs via `pods/exec` and reaches the agent's port by
//! [`Transport`]: the pod IP when it runs inside the cluster, else a local
//! listener backed by port-forward sessions. Port-forward enters the pod's
//! network namespace on the node, and a Kata pod's agent listens inside the
//! guest VM, so the runtime may refuse it (`connection refused`, seen on
//! aether). Outside the cluster, a runc `runtimeClassName` avoids that.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_types::contract::env::{
    CONFORMANCE_API_TOKEN, CONFORMANCE_CALL_RESULTS, CONFORMANCE_MODEL_TOKEN,
};
use daimyo_types::contract::ports;
use daimyo_types::crd::Resources;
use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, Container, ContainerPort, EmptyDirVolumeSource, EnvVar, ExecAction,
    HTTPGetAction, LocalObjectReference, Pod, PodSecurityContext, PodSpec, Probe,
    ResourceRequirements, SeccompProfile, SecurityContext, Volume, VolumeMount,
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
/// The daimyo-sidecar binary in its image.
pub const SIDECAR_BIN: &str = "/daimyo-sidecar";
/// The daimyo-sidecar subcommand serving the kit's fakes behind the proxy.
pub const SIDECAR_CONFORMANCE_MODE: &str = "conformance";
/// The agent's scratch volume, named as in a task pod (§8.3).
const WORKSPACE_VOLUME: &str = "workspace";
/// Where the agent sees its scratch volume, as in a task pod.
const WORKSPACE_MOUNT: &str = "/workspace";
/// Set by kubelet in every pod; its presence means the kit runs in-cluster.
pub const SERVICE_HOST_ENV: &str = "KUBERNETES_SERVICE_HOST";
/// Label every conformance agent pod carries. The chart's
/// `allow-conformance-kit` NetworkPolicy admits the kit's ingress to pods
/// with it, in the tasks namespace the kit runs in (I-D2).
pub const AGENT_POD_LABEL: &str = "daimyo.shdr.ch/conformance-agent";
/// Label a kit that runs in-cluster (a Job, see `docs/ops/conformance-kit.md`)
/// carries, so the NetworkPolicy lets it reach the agent pods.
pub const KIT_POD_LABEL: &str = "daimyo.shdr.ch/conformance-kit";
/// How long an in-cluster run waits for the pod to get an IP.
const POD_IP_TIMEOUT: Duration = Duration::from_secs(120);
/// How often an in-cluster run polls the pod for its IP.
const POD_IP_POLL: Duration = Duration::from_secs(1);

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
    /// `runtimeClassName` for the pod; empty runs it on the cluster's
    /// default runtime (usually runc), which port-forward can reach.
    pub runtime_class: String,
    /// `imagePullSecrets` for private registries.
    pub image_pull_secrets: Vec<String>,
    /// The daimyo-sidecar image, run as `daimyo-sidecar conformance`.
    pub fake_sidecar_image: String,
    /// Agent container port the kit connects to.
    pub agent_port: u16,
    /// CPU, memory and `/workspace` size the agent container declares: the
    /// Agent CR's `spec.resources` when `--agent` is a CR, else the task-pod
    /// defaults. Every `<org>-tasks` namespace carries a ResourceQuota on
    /// limits, so the pod cannot start without them.
    pub resources: Resources,
    /// Service account name; empty (`""`) for none.
    pub service_account: String,
    /// How the kit reaches the agent's port.
    pub transport: Transport,
}

/// How the kit reaches the agent container's port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    /// Dial the pod IP directly: the kit runs inside the cluster network.
    PodIp,
    /// Tunnel through the API server's `pods/portforward`. A Kata pod may
    /// refuse it, because the agent listens inside the guest VM.
    PortForward,
}

impl Transport {
    /// [`Transport::PodIp`] when the kit runs in a pod
    /// ([`SERVICE_HOST_ENV`] is set), else [`Transport::PortForward`].
    pub fn detect() -> Self {
        Self::for_service_host(std::env::var(SERVICE_HOST_ENV).ok().as_deref())
    }

    /// The transport for a [`SERVICE_HOST_ENV`] value: in-cluster when set
    /// and non-empty.
    pub fn for_service_host(service_host: Option<&str>) -> Self {
        match service_host {
            Some(host) if !host.trim().is_empty() => Self::PodIp,
            _ => Self::PortForward,
        }
    }
}

impl Default for KubeConformanceConfig {
    /// `kata` runtime class, the §13.3 agent port, the task-pod default
    /// resources, the daimyo-sidecar image matching this build, and the
    /// [`Transport`] this process's environment implies.
    fn default() -> Self {
        Self {
            namespace: "daimyo-conformance".to_owned(),
            runtime_class: "kata".to_owned(),
            image_pull_secrets: Vec::new(),
            fake_sidecar_image: default_sidecar_image(),
            agent_port: ports::AGENT,
            resources: Resources::default(),
            service_account: String::new(),
            transport: Transport::detect(),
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
    calls: std::sync::Mutex<BTreeMap<String, serde_json::Value>>,
}

impl KubernetesRuntime {
    /// Runs conformance pods with `client` placed by `cfg`.
    pub fn new(client: Client, cfg: KubeConformanceConfig) -> Self {
        Self {
            client,
            cfg,
            canary: std::sync::Mutex::new(None),
            calls: std::sync::Mutex::new(BTreeMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl AgentRuntime for KubernetesRuntime {
    /// Stores the canary and the child-call answers for the sidecar container,
    /// and reports the in-pod contract endpoints at `127.0.0.1`, where
    /// `daimyo-sidecar conformance` binds them.
    async fn prepare(
        &self,
        canary: Canary,
        calls: BTreeMap<String, serde_json::Value>,
    ) -> Result<SidecarEndpoints> {
        *self.canary.lock().expect("kube locks are clean") = Some(canary);
        *self.calls.lock().expect("kube locks are clean") = calls;
        Ok(SidecarEndpoints {
            host: "127.0.0.1".to_owned(),
            model_port: ports::MODEL,
            api_port: ports::API,
        })
    }

    /// Kubernetes can exec, so the secret checks run.
    fn supports_exec(&self) -> bool {
        true
    }

    /// Materializes each mount as a ConfigMap, creates the pod, and resolves
    /// the agent's URL by the configured [`Transport`].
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
        let calls = self.calls.lock().expect("kube locks are clean").clone();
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
            let pod = pod_manifest(image, &env, &self.cfg, &name, &canary, &calls, &kube_mounts);
            pods.create(&PostParams::default(), &pod)
                .await
                .map_err(Error::Kubernetes)?;
            match self.cfg.transport {
                Transport::PodIp => {
                    let ip = wait_for_pod_ip(&pods, &name, POD_IP_TIMEOUT).await?;
                    Ok((pod_ip_url(ip, self.cfg.agent_port)?, None))
                }
                Transport::PortForward => port_forward(
                    self.client.clone(),
                    &self.cfg.namespace,
                    &name,
                    self.cfg.agent_port,
                )
                .await
                .map(|(url, forward)| (url, Some(forward))),
            }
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
/// `daimyo-sidecar conformance` native sidecar. Pure, so the snapshot test
/// pins it.
///
/// The agent container declares `cfg.resources` cpu and memory as both
/// requests and limits, exactly as a task pod does: every `<org>-tasks`
/// namespace carries a ResourceQuota on limits. It also mounts the writable
/// `/workspace` emptyDir a task pod gets, sized `cfg.resources.workspace`
/// and group-owned through the pod's fsGroup, because its root filesystem
/// is read-only.
///
/// The canary tokens land only in the sidecar container's environment; the
/// agent container receives no secret, and no grants file is mounted.
/// The child-call answers `calls` ride the same container's environment, as
/// `DAIMYO_FAKE_CALL_RESULTS`, when there are any.
pub fn pod_manifest(
    image: &str,
    env: &BTreeMap<String, String>,
    cfg: &KubeConformanceConfig,
    name: &str,
    canary: &Canary,
    calls: &BTreeMap<String, serde_json::Value>,
    mounts: &[KubeMount],
) -> Pod {
    let labels = BTreeMap::from([
        ("app".to_owned(), "daimyo-conformance".to_owned()),
        (AGENT_POD_LABEL.to_owned(), "true".to_owned()),
    ]);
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
    let mut volumes: Vec<Volume> = mounts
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
    // The agent's scratch space, sized as in a task pod (§8.3).
    volumes.push(workspace_volume(&cfg.resources));
    let mut agent_mounts: Vec<VolumeMount> = mounts
        .iter()
        .map(|mount| VolumeMount {
            name: mount.volume.clone(),
            mount_path: mount.path.clone(),
            sub_path: Some(mount.key.clone()),
            read_only: Some(true),
            ..Default::default()
        })
        .collect();
    // Writable: the agent's root filesystem is read-only, so conformant
    // agents that write their workspace can only write here, as in a task pod.
    agent_mounts.push(VolumeMount {
        name: WORKSPACE_VOLUME.to_owned(),
        mount_path: WORKSPACE_MOUNT.to_owned(),
        ..Default::default()
    });
    let agent_env: Vec<EnvVar> = env
        .iter()
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: Some(value.clone()),
            ..Default::default()
        })
        .collect();
    let [model_token, api_token] = canary.tokens();
    let mut sidecar_env = vec![
        EnvVar {
            name: CONFORMANCE_MODEL_TOKEN.to_owned(),
            value: Some(model_token.to_owned()),
            ..Default::default()
        },
        EnvVar {
            name: CONFORMANCE_API_TOKEN.to_owned(),
            value: Some(api_token.to_owned()),
            ..Default::default()
        },
    ];
    if !calls.is_empty() {
        sidecar_env.push(EnvVar {
            name: CONFORMANCE_CALL_RESULTS.to_owned(),
            value: Some(serde_json::to_string(calls).expect("call answers are JSON")),
            ..Default::default()
        });
    }
    Pod {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some(cfg.namespace.clone()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
            runtime_class_name: Some(cfg.runtime_class.trim())
                .filter(|class| !class.is_empty())
                .map(str::to_owned),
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
            // Native sidecar: an init container that stays up, started (its
            // proxy and fakes bound) before the agent runs, as in a task pod.
            init_containers: Some(vec![Container {
                name: SIDECAR_CONTAINER.to_owned(),
                image: Some(cfg.fake_sidecar_image.clone()),
                image_pull_policy: Some("IfNotPresent".to_owned()),
                command: Some(vec![
                    SIDECAR_BIN.to_owned(),
                    SIDECAR_CONFORMANCE_MODE.to_owned(),
                ]),
                env: Some(sidecar_env),
                restart_policy: Some("Always".to_owned()),
                // Exec, not httpGet: the sidecar listens on loopback only.
                startup_probe: Some(Probe {
                    failure_threshold: Some(30),
                    ..sidecar_probe()
                }),
                readiness_probe: Some(sidecar_probe()),
                resources: Some(small_resources()),
                security_context: Some(restricted()),
                ..Default::default()
            }]),
            containers: vec![Container {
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
                resources: Some(agent_resources(&cfg.resources)),
                security_context: Some(restricted()),
                ..Default::default()
            }],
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

/// The sidecar's exec probe: `daimyo-sidecar probe` GETs its loopback
/// `/readyz`, which answers 200 once the proxy and fakes are bound.
fn sidecar_probe() -> Probe {
    Probe {
        exec: Some(ExecAction {
            command: Some(vec![SIDECAR_BIN.to_owned(), "probe".to_owned()]),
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

/// Requests and limits for the agent container: the resources' cpu and
/// memory as a task pod declares them, requests from `requests` and
/// defaulting to the limits.
fn agent_resources(resources: &Resources) -> ResourceRequirements {
    ResourceRequirements {
        requests: Some(BTreeMap::from([
            (
                "cpu".to_owned(),
                Quantity(resources.cpu_request().to_owned()),
            ),
            (
                "memory".to_owned(),
                Quantity(resources.memory_request().to_owned()),
            ),
        ])),
        limits: Some(BTreeMap::from([
            ("cpu".to_owned(), Quantity(resources.cpu.clone())),
            ("memory".to_owned(), Quantity(resources.memory.clone())),
        ])),
        ..Default::default()
    }
}

/// The agent's writable `/workspace` emptyDir, sized from the resources'
/// workspace as in a task pod. The pod's fsGroup makes it group-writable for
/// the agent user.
fn workspace_volume(resources: &Resources) -> Volume {
    Volume {
        name: WORKSPACE_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(resources.workspace.clone())),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Polls the pod until it has an IP, failing when it ends or `bound` passes.
async fn wait_for_pod_ip(pods: &Api<Pod>, name: &str, bound: Duration) -> Result<IpAddr> {
    let start = Instant::now();
    loop {
        let pod = pods.get(name).await.map_err(Error::Kubernetes)?;
        let status = pod.status.unwrap_or_default();
        if let Some(ip) = status.pod_ip.as_deref().filter(|ip| !ip.is_empty()) {
            return ip
                .parse()
                .map_err(|error| Error::Runtime(format!("pod {name} IP {ip:?}: {error}")));
        }
        if let Some(phase @ ("Failed" | "Succeeded")) = status.phase.as_deref() {
            return Err(Error::Runtime(format!(
                "pod {name} ended ({phase}) before it got an IP"
            )));
        }
        if start.elapsed() >= bound {
            return Err(Error::Runtime(format!(
                "pod {name} had no IP within {}s",
                bound.as_secs()
            )));
        }
        tokio::time::sleep(POD_IP_POLL).await;
    }
}

/// The agent's base URL at the pod IP.
fn pod_ip_url(ip: IpAddr, port: u16) -> Result<Url> {
    format!("http://{}", SocketAddr::new(ip, port))
        .parse()
        .map_err(|error| Error::Runtime(format!("pod IP URL: {error}")))
}

/// Forwards the pod's agent port to a loopback URL: each accepted TCP
/// connection opens its own port-forward session and is spliced onto it.
/// A Kata pod may refuse these sessions; see the module docs.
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
    /// The port-forward listener; `None` when the kit dials the pod IP.
    forward: Option<tokio::task::JoinHandle<()>>,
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
        if let Some(forward) = &self.forward {
            forward.abort();
        }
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
            .prepare(Canary::generate(), BTreeMap::new())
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
            &BTreeMap::new(),
            &[KubeMount {
                volume: "daimyo-conformance-01j9z8-m0".to_owned(),
                key: "bundle.json".to_owned(),
                path: "/run/config/bundle.json".to_owned(),
            }],
        );
        insta::assert_yaml_snapshot!("conformance-pod", serde_json::to_value(&pod).unwrap());
    }

    #[test]
    fn the_conformance_pod_carries_the_label_the_kit_policy_selects() {
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        let labels = pod.metadata.labels.expect("the pod is labelled");
        assert_eq!(labels[AGENT_POD_LABEL], "true");
        assert_eq!(labels["app"], "daimyo-conformance");
        assert_eq!(AGENT_POD_LABEL, "daimyo.shdr.ch/conformance-agent");
        assert_eq!(KIT_POD_LABEL, "daimyo.shdr.ch/conformance-kit");
    }

    /// The in-cluster kit Job the docs describe labels its pod template, so
    /// the chart's `allow-conformance-kit` policy admits the kit to the agent.
    #[test]
    fn the_documented_kit_job_carries_the_kit_label() {
        let docs = include_str!("../../../deploy/conformance/kit-job.yaml");
        let job: serde_json::Value = docs
            .split("\n---\n")
            .map(|doc| serde_yaml::from_str::<serde_json::Value>(doc).expect("the document parses"))
            .find(|doc| doc["kind"] == "Job")
            .expect("the kit Job is documented");
        let template = &job["spec"]["template"];
        assert_eq!(template["metadata"]["labels"][KIT_POD_LABEL], "true");
        assert!(
            template["spec"]["containers"][0]["resources"]["limits"]["memory"].is_string(),
            "the kit pod declares limits: every <org>-tasks ResourceQuota requires them"
        );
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
            &BTreeMap::new(),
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
        assert_eq!(
            spec.containers.len(),
            1,
            "only the agent is a main container"
        );
        let sidecar = &spec.init_containers.as_ref().unwrap()[0];
        assert_eq!(sidecar.name, SIDECAR_CONTAINER);
        let sidecar_env: BTreeMap<&str, &str> = sidecar
            .env
            .as_ref()
            .unwrap()
            .iter()
            .map(|var| (var.name.as_str(), var.value.as_deref().unwrap_or("")))
            .collect();
        assert_eq!(sidecar_env[CONFORMANCE_MODEL_TOKEN], "model-canary");
        assert_eq!(sidecar_env[CONFORMANCE_API_TOKEN], "api-canary");
    }

    #[test]
    fn the_sidecar_runs_conformance_mode_without_a_grants_file() {
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        let spec = pod.spec.as_ref().unwrap();
        let sidecar = &spec.init_containers.as_ref().unwrap()[0];
        assert_eq!(
            sidecar.command.as_deref(),
            Some(&["/daimyo-sidecar".to_owned(), "conformance".to_owned()][..])
        );
        assert_eq!(
            sidecar.restart_policy.as_deref(),
            Some("Always"),
            "a native sidecar, up before the agent starts"
        );
        let probe = sidecar.startup_probe.as_ref().unwrap().exec.as_ref();
        assert_eq!(
            probe.unwrap().command.as_deref(),
            Some(&["/daimyo-sidecar".to_owned(), "probe".to_owned()][..])
        );
        assert!(
            sidecar.volume_mounts.is_none(),
            "the sidecar needs no grants volume"
        );
        assert!(
            spec.volumes
                .as_ref()
                .unwrap()
                .iter()
                .all(|volume| volume.secret.is_none() && volume.config_map.is_none()),
            "no grants Secret or file backs the conformance pod"
        );
    }

    #[test]
    fn an_empty_runtime_class_uses_the_cluster_default() {
        let cfg = KubeConformanceConfig {
            runtime_class: String::new(),
            ..test_config()
        };
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &cfg,
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        assert_eq!(pod.spec.unwrap().runtime_class_name, None);
    }

    #[test]
    fn the_sidecar_carries_the_call_answers_only_when_there_are_some() {
        let sidecar_env = |calls: &BTreeMap<String, serde_json::Value>| {
            let pod = pod_manifest(
                "registry.example/echo@sha256:0123",
                &test_env(),
                &test_config(),
                "daimyo-conformance-x",
                &Canary::generate(),
                calls,
                &[],
            );
            pod.spec.unwrap().init_containers.unwrap()[0]
                .env
                .clone()
                .unwrap()
        };
        let answers = BTreeMap::from([("echo.say".to_owned(), serde_json::json!({"echo": {}}))]);
        let with = sidecar_env(&answers);
        let value = with
            .iter()
            .find(|var| var.name == CONFORMANCE_CALL_RESULTS)
            .and_then(|var| var.value.as_deref())
            .expect("the answers ride the sidecar's environment");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(value).unwrap(),
            serde_json::json!({"echo.say": {"echo": {}}})
        );
        assert!(
            !sidecar_env(&BTreeMap::new())
                .iter()
                .any(|var| var.name == CONFORMANCE_CALL_RESULTS)
        );
    }

    #[test]
    fn every_container_declares_limits_and_a_cr_resources_are_honored() {
        let cfg = KubeConformanceConfig {
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "1Gi".to_owned(),
                workspace: "4Gi".to_owned(),
                requests: None,
            },
            ..test_config()
        };
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &cfg,
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        let spec = pod.spec.as_ref().unwrap();
        let sidecar = &spec.init_containers.as_ref().unwrap()[0];
        for container in spec.containers.iter().chain([sidecar]) {
            let resources = container
                .resources
                .as_ref()
                .unwrap_or_else(|| panic!("{} declares no resources", container.name));
            for kind in ["cpu", "memory"] {
                assert!(
                    resources
                        .limits
                        .as_ref()
                        .is_some_and(|limits| limits.contains_key(kind)),
                    "{} must limit {kind}: every <org>-tasks ResourceQuota requires limits",
                    container.name
                );
                assert!(
                    resources
                        .requests
                        .as_ref()
                        .is_some_and(|requests| requests.contains_key(kind)),
                    "{} must request {kind}",
                    container.name
                );
            }
        }
        // The agent's quantities are the CR's, requests == limits as in a task pod.
        let agent = spec.containers[0].resources.as_ref().unwrap();
        assert_eq!(
            agent.limits.as_ref().unwrap()["cpu"],
            Quantity("500m".to_owned())
        );
        assert_eq!(
            agent.limits.as_ref().unwrap()["memory"],
            Quantity("1Gi".to_owned())
        );
        assert_eq!(agent.requests, agent.limits);
        // The sidecar's match the launcher's task-pod sidecar.
        let sidecar = sidecar.resources.as_ref().unwrap();
        assert_eq!(
            sidecar.limits.as_ref().unwrap()["cpu"],
            Quantity("50m".to_owned())
        );
        assert_eq!(
            sidecar.limits.as_ref().unwrap()["memory"],
            Quantity("64Mi".to_owned())
        );
    }

    #[test]
    fn without_cr_resources_the_agent_gets_the_task_pod_defaults() {
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        let spec = pod.spec.as_ref().unwrap();
        let agent = spec.containers[0].resources.as_ref().unwrap();
        assert_eq!(
            agent.limits.as_ref().unwrap()["cpu"],
            Quantity("1".to_owned())
        );
        assert_eq!(
            agent.limits.as_ref().unwrap()["memory"],
            Quantity("2Gi".to_owned())
        );
        let workspace = spec
            .volumes
            .as_ref()
            .unwrap()
            .iter()
            .find(|volume| volume.name == WORKSPACE_VOLUME)
            .expect("the workspace volume exists");
        assert_eq!(
            workspace.empty_dir.as_ref().unwrap().size_limit,
            Some(Quantity("2Gi".to_owned()))
        );
    }

    #[test]
    fn the_agent_mounts_a_writable_workspace_sized_from_the_resources() {
        let cfg = KubeConformanceConfig {
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "1Gi".to_owned(),
                workspace: "4Gi".to_owned(),
                requests: None,
            },
            ..test_config()
        };
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &cfg,
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
            &[],
        );
        let spec = pod.spec.as_ref().unwrap();
        let volume = spec
            .volumes
            .as_ref()
            .unwrap()
            .iter()
            .find(|volume| volume.name == WORKSPACE_VOLUME)
            .expect("the workspace volume exists");
        assert_eq!(
            volume.empty_dir.as_ref().unwrap().size_limit,
            Some(Quantity("4Gi".to_owned())),
            "the emptyDir is sized from the resources' workspace, as in a task pod"
        );
        let agent = &spec.containers[0];
        let mount = agent
            .volume_mounts
            .as_ref()
            .unwrap()
            .iter()
            .find(|mount| mount.mount_path == WORKSPACE_MOUNT)
            .expect("the agent mounts /workspace");
        assert_eq!(mount.name, WORKSPACE_VOLUME);
        assert_ne!(
            mount.read_only,
            Some(true),
            "the agent's root filesystem is read-only; its workspace must not be"
        );
        // Ownership as in a task pod: the fsGroup makes the emptyDir
        // group-writable for the agent user.
        assert_eq!(
            spec.security_context.as_ref().unwrap().fs_group,
            Some(65534)
        );
    }

    #[test]
    fn the_transport_follows_where_the_kit_runs() {
        assert_eq!(
            Transport::for_service_host(Some("10.96.0.1")),
            Transport::PodIp
        );
        assert_eq!(
            Transport::for_service_host(Some(" ")),
            Transport::PortForward
        );
        assert_eq!(Transport::for_service_host(None), Transport::PortForward);
    }

    #[test]
    fn pod_ip_urls_bracket_ipv6() {
        assert_eq!(
            pod_ip_url("10.42.0.7".parse().unwrap(), 8080)
                .unwrap()
                .as_str(),
            "http://10.42.0.7:8080/"
        );
        assert_eq!(
            pod_ip_url("fd00::7".parse().unwrap(), 8080)
                .unwrap()
                .as_str(),
            "http://[fd00::7]:8080/"
        );
    }

    /// A fake API server that accepts the ConfigMaps and the pod, and reports
    /// the pod at `10.42.0.7`; every DELETE path is recorded.
    async fn accepting_api() -> (Client, Arc<parking_lot::Mutex<Vec<String>>>) {
        use axum::extract::Path;
        use axum::http::{Method, StatusCode, Uri};
        let deleted = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let not_found = {
            let deleted = deleted.clone();
            move |method: Method, uri: Uri| {
                let deleted = deleted.clone();
                async move {
                    if method == Method::DELETE {
                        deleted.lock().push(uri.path().to_owned());
                    }
                    (
                        StatusCode::NOT_FOUND,
                        axum::Json(serde_json::json!({
                            "kind": "Status", "apiVersion": "v1", "metadata": {},
                            "status": "Failure", "reason": "NotFound", "code": 404,
                        })),
                    )
                }
            }
        };
        let created =
            |body: axum::Json<serde_json::Value>| async move { (StatusCode::CREATED, body) };
        let pod = |Path((ns, name)): Path<(String, String)>| async move {
            axum::Json(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "namespace": ns},
                "status": {"phase": "Pending", "podIP": "10.42.0.7"},
            }))
        };
        let app = axum::Router::new()
            .route(
                "/api/v1/namespaces/{ns}/configmaps",
                axum::routing::post(created),
            )
            .route("/api/v1/namespaces/{ns}/pods", axum::routing::post(created))
            .route(
                "/api/v1/namespaces/{ns}/pods/{name}",
                axum::routing::get(pod).fallback(not_found.clone()),
            )
            .fallback(not_found);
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
    async fn an_in_cluster_run_dials_the_pod_ip() {
        let (client, deleted) = accepting_api().await;
        let runtime = KubernetesRuntime::new(
            client,
            KubeConformanceConfig {
                transport: Transport::PodIp,
                ..KubeConformanceConfig::default()
            },
        );
        runtime
            .prepare(Canary::generate(), BTreeMap::new())
            .await
            .unwrap();
        let agent = runtime
            .start("agent:latest", BTreeMap::new(), Vec::new())
            .await
            .expect("the pod starts");
        assert_eq!(agent.base_url().as_str(), "http://10.42.0.7:8080/");
        agent.stop().await.expect("stop deletes the pod");
        let deleted = deleted.lock().clone();
        assert!(
            deleted
                .iter()
                .any(|path| path.contains("/pods/daimyo-conformance-")),
            "the pod was deleted: {deleted:?}"
        );
    }

    #[test]
    fn config_maps_mount_as_read_only_files() {
        let pod = pod_manifest(
            "registry.example/echo@sha256:0123",
            &test_env(),
            &test_config(),
            "daimyo-conformance-x",
            &Canary::generate(),
            &BTreeMap::new(),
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
