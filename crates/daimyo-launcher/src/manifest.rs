//! The Kubernetes objects one task is made of (§8.3).

use std::collections::BTreeMap;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, ConfigMapVolumeSource, Container, EmptyDirVolumeSource, EnvVar,
    ExecAction, HTTPGetAction, KeyToPath, LocalObjectReference, PersistentVolumeClaim,
    PersistentVolumeClaimSpec, PersistentVolumeClaimVolumeSource, Pod, PodSecurityContext, PodSpec,
    Probe, ResourceRequirements, SeccompProfile, Secret, SecretVolumeSource, SecurityContext,
    TypedLocalObjectReference, Volume, VolumeMount, VolumeResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::DynamicObject;
use sha2::{Digest, Sha256};

use daimyo_types::contract::{env, ports};
use daimyo_types::crd::Resources;
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::memory::MEMORY_ROOT;

use crate::spec::{
    DEFAULT_NIX_STORE_SIZE_LIMIT, JournalRestore, KataConfig, LaunchSpec, LaunchTarget, NixConfig,
    WorkspaceVolume,
};

/// Label carrying the org name.
pub const LABEL_ORG: &str = "daimyo.shdr.ch/org";
/// Label carrying the project name.
pub const LABEL_PROJECT: &str = "daimyo.shdr.ch/project";
/// Label carrying the agent name.
pub const LABEL_AGENT: &str = "daimyo.shdr.ch/agent";
/// Label carrying the task id.
pub const LABEL_TASK: &str = "daimyo.shdr.ch/task";
/// Pods allowed to reach the Kubernetes API through their sidecar.
pub const LABEL_KUBERNETES: &str = "daimyo.shdr.ch/kubernetes";

/// Name of the native sidecar container.
pub const SIDECAR_CONTAINER: &str = "daimyo-sidecar";
/// Absolute path of the sidecar binary inside its image.
///
/// The image is distroless: no shell and no `PATH` lookup, so every exec,
/// probe and init-container command names the binary by this path (§11a.2).
pub const SIDECAR_BIN: &str = "/daimyo-sidecar";

/// The command line running the sidecar binary with `args`. Every exec,
/// probe and init container builds its command here, so none can name the
/// binary any other way.
pub(crate) fn sidecar_argv<S: AsRef<str>>(args: &[S]) -> Vec<String> {
    std::iter::once(SIDECAR_BIN)
        .chain(args.iter().map(AsRef::as_ref))
        .map(str::to_owned)
        .collect()
}

/// Name of the agent container.
pub const AGENT_CONTAINER: &str = "agent";

/// Name of the minimal read-only result-capture container in command pods (§8.6, 1.8).
///
/// Stays alive until SIGTERM (when `Backend::finish` deletes the pod) with
/// `/workspace/output` mounted read-only and zero secrets, so `wait_command`
/// can exec `daimyo-sidecar read-result` after the `agent` container exits
/// without racing kubelet native-sidecar shutdown.
pub const RESULT_READER_CONTAINER: &str = "result-reader";

/// Volume and mount of the grants Secret (sidecar only).
const GRANTS_VOLUME: &str = "grants";
/// Where the sidecar reads `/grants/grants.json`.
const GRANTS_MOUNT: &str = "/grants";
/// Key of the grants file inside the Secret.
pub(crate) const GRANTS_KEY: &str = "grants.json";

/// Volume of the live grants copy (sidecar only): a `medium: Memory` emptyDir
/// the engine installs each renewed grants file into through `pods/exec`
/// (`daimyo-sidecar install-grants`). The Secret mount alone never refreshes
/// on a Kata pod, and the credentials in it must not reach a disk.
const GRANTS_LIVE_VOLUME: &str = "grants-live";
/// Where the sidecar reads the live grants copy (`DAIMYO_SIDECAR_GRANTS_LIVE`
/// defaults to the same path).
const GRANTS_LIVE_MOUNT: &str = "/grants-live";
/// Size cap of the live grants volume: one small JSON file plus its temp copy.
const GRANTS_LIVE_SIZE: &str = "1Mi";

/// Volume and mount of the config bundle (agent only).
const CONFIG_VOLUME: &str = "config";
/// Directory holding the agent's `/run/config/bundle.json`.
const CONFIG_MOUNT: &str = "/run/config";
/// Key of the bundle inside the ConfigMap.
pub(crate) const CONFIG_KEY: &str = "bundle.json";
/// Credential-free client configuration, projected from the existing ConfigMap.
const KUBECONFIG_KEY: &str = "kubeconfig";
const KUBECONFIG_PATH: &str = "/run/daimyo/kubeconfig";

/// The agent's scratch volume.
const WORKSPACE_VOLUME: &str = "workspace";
/// Where the agent sees its scratch volume.
const WORKSPACE_MOUNT: &str = "/workspace";
/// Dedicated emptyDir holding staged file inputs, mounted read-only in the
/// workload container and writable only in trusted staging containers (§8.6).
const INPUTS_VOLUME: &str = "inputs";
/// Size limit of the inputs emptyDir: accommodates the 1 GiB combined input
/// budget plus temporary files during atomic replacement.
const INPUTS_VOLUME_SIZE: &str = "2Gi";
/// Where a task's file inputs land (§11c.2, §8.6).
const INPUTS_MOUNT: &str = "/workspace/inputs";
/// Writable sidecar alias; Kata must share the whole workspace, not a subPath.
const LIVE_WORKSPACE_MOUNT: &str = "/live-workspace";
/// Disjoint writable mount of [`INPUTS_VOLUME`] in the sidecar so live turn
/// input delivery populates and prunes slots without nesting under a RO mount.
const LIVE_INPUTS_MOUNT: &str = "/live-inputs";
/// Environment variable pointing the sidecar's live `/inputs` server at
/// [`LIVE_INPUTS_MOUNT`].
const LIVE_INPUTS_DIR_ENV: &str = "DAIMYO_LIVE_INPUTS_DIR";
/// The sidecar's spool emptyDir: snapshot archives land here, never on the
/// read-only workspace mount.
const SPOOL_VOLUME: &str = "sidecar-spool";
/// Where the sidecar writes its snapshot spool.
const SPOOL_MOUNT: &str = "/sidecar-spool";
/// Name of the restore init container, ahead of the native sidecar.
const RESTORE_CONTAINER: &str = "restore-workspace";
/// Name of the journal-restore init container, after the workspace restore (§8.7).
const RESTORE_JOURNAL_CONTAINER: &str = "restore-journal";
/// Name of the init container that fetches a task's file inputs (§11c.2).
pub const INPUTS_CONTAINER: &str = "fetch-inputs";
/// Name of the init container that fetches the mounted memory stores (§11c.3).
pub const MEMORY_CONTAINER: &str = "fetch-memory";
/// Name of the combined init container that runs workspace restore, memory
/// fetch (in parallel) and input fetch in a single Kata container lifecycle.
pub const BOOTSTRAP_CONTAINER: &str = "bootstrap";
/// Name of the init container that copies the static `nix` binary and
/// initializes `/nix` when `config.nix.image` is configured.
pub const INSTALL_NIX_CONTAINER: &str = "install-nix";
/// Command run inside [`INSTALL_NIX_CONTAINER`].
const INSTALL_NIX_BIN: &str = "/install-nix";
/// Shared emptyDir holding the static `nix` binary and CA bundle.
const NIX_BIN_VOLUME: &str = "nix-bin";
/// Mount point of [`NIX_BIN_VOLUME`] in both `install-nix` (RW) and `agent` (RO).
const NIX_OPT_MOUNT: &str = "/opt/daimyo/nix";
/// Directory appended to `PATH` inside the `agent` container.
const NIX_BIN_PATH: &str = "/opt/daimyo/nix/bin";
/// CA bundle copied by `install-nix` for the static `nix` binary's TLS stack.
const NIX_SSL_CERT_FILE: &str = "/opt/daimyo/nix/etc/ssl/certs/ca-certificates.crt";
/// Size cap of [`NIX_BIN_VOLUME`]: static `nix` (~40 MiB) + symlinks + CA bundle.
const NIX_BIN_SIZE: &str = "128Mi";
/// Writable emptyDir mounted at `/nix` outside `/workspace` so it never enters
/// the session journal.
const NIX_STORE_VOLUME: &str = "nix-store";
/// Mount point of [`NIX_STORE_VOLUME`].
const NIX_STORE_MOUNT: &str = "/nix";
/// Volume projecting `nix.conf` from the per-task ConfigMap into `/etc/nix`.
const NIX_CONFIG_VOLUME: &str = "nix-config";
/// Directory mounted read-only holding `nix.conf`.
const NIX_CONFIG_MOUNT: &str = "/etc/nix";
/// Key of `nix.conf` inside the per-task ConfigMap.
pub(crate) const NIX_CONFIG_KEY: &str = "nix.conf";
/// Baseline `PATH` used when the agent container's `LaunchSpec.env` does not
/// declare `PATH`, preserving Python venvs (`/opt/venv/bin`), Rust toolchains
/// (`/opt/cargo/bin`), and standard Debian/Alpine system paths alongside Nix.
const DEFAULT_AGENT_PATH: &str =
    "/opt/venv/bin:/opt/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
/// Volume of the fetch lists too long for an argument (init containers
/// only): the same Secret as the grants, a different set of keys.
const FETCH_VOLUME: &str = "fetch-lists";
/// Where an init container reads a mounted fetch list.
const FETCH_MOUNT: &str = "/fetch";
/// Key of the file-input list inside the Secret, zstd-compressed.
pub(crate) const INPUTS_LIST_KEY: &str = "inputs.json.zst";
/// Key of the memory fetch list inside the Secret, zstd-compressed.
pub(crate) const MEMORY_LIST_KEY: &str = "memory.json.zst";
/// The longest fetch list an init container takes as an argument. Linux
/// refuses to start a program with one argument over 128 KiB
/// (`MAX_ARG_STRLEN`), so a pod whose list is longer never starts: about 250
/// presigned URLs. A longer list is mounted as a file instead, which needs a
/// sidecar that reads `--list-file`; a shorter one stays an argument, so a
/// session pinned to an older sidecar image still starts.
pub(crate) const MAX_LIST_ARG_BYTES: usize = 96 * 1024;
/// Prefix of a memory store's volume name (§11c.3).
const MEMORY_VOLUME_PREFIX: &str = "mem-";
/// Longest store-name part of a memory volume name: with the prefix, the
/// separator and the four checksum digits the whole stays inside the 63
/// characters a DNS-1123 label allows.
const MEMORY_VOLUME_STORE_CHARS: usize = 51;
/// Size cap of one memory store's emptyDir: what a mount may fetch at most,
/// [`daimyo_types::memory::MAX_MOUNT_BYTES`] (256 MiB, §17) — the engine
/// refuses a larger fetch, so the volume can never overflow.
const MEMORY_VOLUME_SIZE: &str = "256Mi";

/// Grace added to the task deadline for `activeDeadlineSeconds` (§8.3).
const DEADLINE_GRACE: chrono::TimeDelta = chrono::TimeDelta::seconds(300);

/// uid/gid the containers run as; outside the root range.
const RUN_AS: i64 = 65534;

/// The three objects a task creates, named `task-<id>`, `task-<id>-grants`,
/// `task-<id>-config`.
pub(crate) struct TaskObjects {
    /// The grants Secret.
    pub secret: Secret,
    /// The config bundle ConfigMap.
    pub config_map: ConfigMap,
    /// The task pod.
    pub pod: Pod,
}

/// Builds the Secret, ConfigMap, and Pod for one task (§8.3).
pub(crate) fn task_objects(spec: &LaunchSpec, cfg: &KataConfig) -> TaskObjects {
    let labels = labels(spec);
    let meta = |suffix: &str| ObjectMeta {
        name: Some(object_name(&spec.target.workload, suffix)),
        namespace: Some(spec.namespace.clone()),
        labels: Some(labels.clone()),
        ..ObjectMeta::default()
    };
    TaskObjects {
        secret: secret(&meta("-grants"), spec),
        config_map: config_map(&meta("-config"), spec, cfg),
        pod: pod(&meta(""), spec, cfg),
    }
}

/// Builds the Secret, ConfigMap and Pod objects for a durable model-free
/// command task (§8.6, 1.8).
pub(crate) fn command_task_objects(
    spec: &LaunchSpec,
    cmd: &daimyo_types::command_task::CommandTaskSpec,
    cfg: &KataConfig,
) -> TaskObjects {
    let mut objects = task_objects(spec, cfg);
    let input_json = serde_json::to_string(&cmd.input).unwrap_or_else(|_| "{}".to_owned());
    objects
        .config_map
        .data
        .get_or_insert_with(BTreeMap::new)
        .insert("input.json".to_owned(), input_json);

    let sidecar_image = if spec.sidecar_image.is_empty() {
        cfg.sidecar_image.clone()
    } else {
        spec.sidecar_image.clone()
    };

    if let Some(pod_spec) = objects.pod.spec.as_mut() {
        pod_spec.restart_policy = Some("Never".to_owned());
        pod_spec.volumes.get_or_insert_with(Vec::new).push(Volume {
            name: "command-output".to_owned(),
            empty_dir: Some(EmptyDirVolumeSource::default()),
            ..Volume::default()
        });
        // Mount command-output read-only onto the native sidecar (`init_containers`).
        if let Some(inits) = pod_spec.init_containers.as_mut() {
            for container in inits {
                if container.name == SIDECAR_CONTAINER {
                    container
                        .volume_mounts
                        .get_or_insert_with(Vec::new)
                        .push(VolumeMount {
                            name: "command-output".to_owned(),
                            mount_path: "/workspace/output".to_owned(),
                            read_only: Some(true),
                            ..VolumeMount::default()
                        });
                }
            }
        }
        for container in &mut pod_spec.containers {
            if container.name == AGENT_CONTAINER {
                container.command = Some(cmd.command.clone());
                container.args = None;
                container.readiness_probe = None;
                let env = container.env.get_or_insert_with(Vec::new);
                env.push(EnvVar {
                    name: "DAIMYO_INPUT_PATH".to_owned(),
                    value: Some("/workspace/input.json".to_owned()),
                    ..EnvVar::default()
                });
                env.push(EnvVar {
                    name: "DAIMYO_OUTPUT_DIR".to_owned(),
                    value: Some("/workspace/output".to_owned()),
                    ..EnvVar::default()
                });
                let mounts = container.volume_mounts.get_or_insert_with(Vec::new);
                mounts.push(VolumeMount {
                    name: "config".to_owned(),
                    mount_path: "/workspace/input.json".to_owned(),
                    sub_path: Some("input.json".to_owned()),
                    read_only: Some(true),
                    ..VolumeMount::default()
                });
                mounts.push(VolumeMount {
                    name: "command-output".to_owned(),
                    mount_path: "/workspace/output".to_owned(),
                    read_only: Some(false),
                    ..VolumeMount::default()
                });
            }
        }
        // Regular container holding `/workspace/output` read-only with no
        // secrets so `wait_command` can exec `read-result` after `agent` exits.
        pod_spec.containers.push(Container {
            name: RESULT_READER_CONTAINER.to_owned(),
            image: Some(sidecar_image),
            image_pull_policy: Some(cfg.image_pull_policy.clone()),
            command: Some(sidecar_argv(&["hold"])),
            security_context: Some(restricted_security_context()),
            volume_mounts: Some(vec![VolumeMount {
                name: "command-output".to_owned(),
                mount_path: "/workspace/output".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            }]),
            resources: Some(ResourceRequirements {
                requests: Some(quantities("10m", "16Mi")),
                limits: Some(quantities("100m", "64Mi")),
                ..ResourceRequirements::default()
            }),
            ..Container::default()
        });
    }
    objects
}

/// `task-<id>[-grants|-config]`, lowercase: ULIDs render uppercase, but
/// object names must be lowercase RFC 1123. A session pod's name uses its
/// session id, exactly as it did before workloads were explicit.
pub(crate) fn object_name(workload: &daimyo_types::workload::Workload, suffix: &str) -> String {
    format!("task-{workload}{suffix}").to_lowercase()
}

fn has_kubernetes_grant(spec: &LaunchSpec) -> bool {
    spec.grants
        .grants
        .iter()
        .any(|grant| matches!(grant, IssuedGrant::Kubernetes { .. }))
}

fn labels(spec: &LaunchSpec) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::from([
        (LABEL_ORG.to_owned(), spec.target.org.to_string()),
        (LABEL_PROJECT.to_owned(), spec.target.project.to_string()),
        (LABEL_AGENT.to_owned(), spec.target.agent.to_string()),
        (LABEL_TASK.to_owned(), spec.target.workload.to_string()),
    ]);
    if has_kubernetes_grant(spec) {
        labels.insert(LABEL_KUBERNETES.to_owned(), "true".to_owned());
    }
    labels
}

fn secret(meta: &ObjectMeta, spec: &LaunchSpec) -> Secret {
    let mut data = grants_data(&spec.grants);
    for (key, list) in mounted_lists(spec) {
        let packed = zstd::encode_all(list.as_bytes(), 19).expect("zstd writes to memory");
        data.insert(key.to_owned(), ByteString(packed));
    }
    Secret {
        metadata: meta.clone(),
        type_: Some("Opaque".to_owned()),
        data: Some(data),
        ..Secret::default()
    }
}

/// The fetch lists of `spec` that are mounted as files, as (Secret key, the
/// list): those longer than [`MAX_LIST_ARG_BYTES`].
fn mounted_lists(spec: &LaunchSpec) -> Vec<(&'static str, &str)> {
    [
        (INPUTS_LIST_KEY, spec.files.as_deref()),
        (MEMORY_LIST_KEY, spec.memory_fetch.as_deref()),
    ]
    .into_iter()
    .filter_map(|(key, list)| Some((key, list?)))
    .filter(|(_, list)| list.len() > MAX_LIST_ARG_BYTES)
    .collect()
}

/// How a fetch init container is given `list`: as the `--list` argument, or
/// as `--list-file` naming the mounted `key` when it is too long for one.
fn list_argument(list: &str, key: &str) -> [String; 2] {
    if list.len() > MAX_LIST_ARG_BYTES {
        ["--list-file".to_owned(), format!("{FETCH_MOUNT}/{key}")]
    } else {
        ["--list".to_owned(), list.to_owned()]
    }
}

/// The read-only mount of the fetch lists, for an init container whose list
/// is mounted.
fn fetch_mount() -> VolumeMount {
    VolumeMount {
        name: FETCH_VOLUME.to_owned(),
        mount_path: FETCH_MOUNT.to_owned(),
        read_only: Some(true),
        ..VolumeMount::default()
    }
}

/// The volume of the mounted fetch lists: their keys of the grants Secret
/// and nothing else of it.
fn fetch_volume(spec: &LaunchSpec, keys: &[&str]) -> Volume {
    Volume {
        name: FETCH_VOLUME.to_owned(),
        secret: Some(SecretVolumeSource {
            secret_name: Some(object_name(&spec.target.workload, "-grants")),
            items: Some(
                keys.iter()
                    .map(|key| KeyToPath {
                        key: (*key).to_owned(),
                        path: (*key).to_owned(),
                        ..KeyToPath::default()
                    })
                    .collect(),
            ),
            ..SecretVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// The grants Secret's `data`: the grants file under [`GRANTS_KEY`]. `data`
/// is base64 on the wire; the apiserver stores exactly these bytes.
pub(crate) fn grants_data(grants: &GrantsFile) -> BTreeMap<String, ByteString> {
    let file = serde_json::to_vec(grants).expect("grants serialize");
    BTreeMap::from([(GRANTS_KEY.to_owned(), ByteString(file))])
}

fn config_map(meta: &ObjectMeta, spec: &LaunchSpec, cfg: &KataConfig) -> ConfigMap {
    let mut data = BTreeMap::from([(CONFIG_KEY.to_owned(), spec.config_bundle.to_string())]);
    if has_kubernetes_grant(spec) {
        // JSON is valid kubeconfig YAML; no upstream CA or credential leaves the Secret.
        let kubeconfig = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [{"name": "daimyo", "cluster": {
                "server": format!("http://127.0.0.1:{}", ports::KUBERNETES),
            }}],
            "contexts": [{"name": "daimyo", "context": {"cluster": "daimyo"}}],
            "current-context": "daimyo",
            "users": [],
        });
        data.insert(KUBECONFIG_KEY.to_owned(), kubeconfig.to_string());
    }
    if let Some(nix) = &cfg.nix {
        data.insert(NIX_CONFIG_KEY.to_owned(), render_nix_conf(nix));
    }
    ConfigMap {
        metadata: meta.clone(),
        data: Some(data),
        ..ConfigMap::default()
    }
}

/// Renders single-user `/etc/nix/nix.conf` for ephemeral Kata pods.
fn render_nix_conf(nix: &NixConfig) -> String {
    let mut lines = vec![
        "experimental-features = nix-command flakes".to_owned(),
        "sandbox = false".to_owned(),
        "build-users-group =".to_owned(),
        "auto-optimise-store = false".to_owned(),
        "connect-timeout = 5".to_owned(),
        "fallback = true".to_owned(),
    ];
    if !nix.substituters.is_empty() {
        lines.push(format!("substituters = {}", nix.substituters.join(" ")));
    }
    if !nix.trusted_public_keys.is_empty() {
        lines.push(format!(
            "trusted-public-keys = {}",
            nix.trusted_public_keys.join(" ")
        ));
    }
    lines.push(String::new());
    lines.join("\n")
}

/// Returns `PATH` with [`NIX_BIN_PATH`] guaranteed present.
fn path_with_nix(existing: Option<&str>) -> String {
    match existing.map(str::trim).filter(|value| !value.is_empty()) {
        Some(path) if path.split(':').any(|segment| segment == NIX_BIN_PATH) => path.to_owned(),
        Some(path) => format!("{path}:{NIX_BIN_PATH}"),
        None => format!("{DEFAULT_AGENT_PATH}:{NIX_BIN_PATH}"),
    }
}

fn pod(meta: &ObjectMeta, spec: &LaunchSpec, cfg: &KataConfig) -> Pod {
    let sidecar_image = if spec.sidecar_image.is_empty() {
        cfg.sidecar_image.clone()
    } else {
        spec.sidecar_image.clone()
    };
    let pull_secrets = if cfg.image_pull_secrets.is_empty() {
        None
    } else {
        Some(
            cfg.image_pull_secrets
                .iter()
                .map(|name| LocalObjectReference { name: name.clone() })
                .collect(),
        )
    };
    let memory = memory_volumes(spec);
    let mut init = Vec::new();
    let sidecar_init_steps = usize::from(spec.restore.is_some())
        + usize::from(spec.journal_restore.is_some())
        + usize::from(spec.memory_fetch.is_some())
        + usize::from(spec.files.is_some());
    if cfg.combined_bootstrap && sidecar_init_steps >= 2 {
        init.push(bootstrap(cfg, &sidecar_image, spec, &memory));
    } else {
        if spec.restore.is_some() {
            init.push(restore(cfg, &sidecar_image, spec));
        }
        if let Some(journal) = &spec.journal_restore {
            init.push(restore_journal(cfg, &sidecar_image, spec, journal));
        }
        if spec.memory_fetch.is_some() {
            init.push(fetch_memory(cfg, &sidecar_image, spec, &memory));
        }
        if spec.files.is_some() {
            init.push(fetch_inputs(cfg, &sidecar_image, spec));
        }
    }
    if let Some(nix) = &cfg.nix {
        init.push(install_nix(cfg, spec, nix));
    }
    init.push(sidecar(cfg, &sidecar_image, spec, &memory));
    let mut volumes = vec![
        grants_volume(spec),
        grants_live_volume(),
        config_volume(spec),
        workspace_volume(spec),
    ];
    if spec.readonly_inputs {
        volumes.push(inputs_volume());
    }
    volumes.extend(memory.iter().map(memory_volume));
    volumes.extend(spec.mounts.iter().map(claim_volume));
    let mounted: Vec<&str> = mounted_lists(spec)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    if !mounted.is_empty() {
        volumes.push(fetch_volume(spec, &mounted));
    }
    if spec.workspace_readonly_in_sidecar
        || spec.restore.is_some()
        || spec.journal_restore.is_some()
    {
        volumes.push(spool_volume());
    }
    if let Some(nix) = &cfg.nix {
        volumes.push(nix_bin_volume());
        volumes.push(nix_store_volume(nix));
        volumes.push(nix_config_volume(spec));
    }
    Pod {
        metadata: meta.clone(),
        spec: Some(PodSpec {
            runtime_class_name: Some(cfg.runtime_class.clone()),
            priority_class_name: (!cfg.priority_class.is_empty())
                .then(|| cfg.priority_class.clone()),
            restart_policy: Some("Never".to_owned()),
            automount_service_account_token: Some(false),
            active_deadline_seconds: Some(active_deadline(spec)),
            // No service account at all: the sandbox tier forbids standing credentials.
            service_account_name: Some("".to_owned()),
            image_pull_secrets: pull_secrets,
            security_context: Some(pod_security_context()),
            init_containers: Some(init),
            containers: vec![agent(spec, cfg, &memory)],
            volumes: Some(volumes),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

/// Seconds from now until the deadline, plus the 300 s grace, at least 1.
fn active_deadline(spec: &LaunchSpec) -> i64 {
    let until = spec.deadline + DEADLINE_GRACE - chrono::Utc::now();
    until.num_seconds().max(1)
}

fn pod_security_context() -> PodSecurityContext {
    PodSecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(RUN_AS),
        run_as_group: Some(RUN_AS),
        fs_group: Some(RUN_AS),
        seccomp_profile: Some(runtime_default()),
        ..PodSecurityContext::default()
    }
}

fn sidecar(cfg: &KataConfig, image: &str, spec: &LaunchSpec, memory: &[MemoryVolume]) -> Container {
    let mut mounts = vec![
        VolumeMount {
            name: GRANTS_VOLUME.to_owned(),
            mount_path: GRANTS_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        },
        VolumeMount {
            name: GRANTS_LIVE_VOLUME.to_owned(),
            mount_path: GRANTS_LIVE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        },
    ];
    if spec.workspace_readonly_in_sidecar {
        mounts.push(VolumeMount {
            name: WORKSPACE_VOLUME.to_owned(),
            mount_path: WORKSPACE_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        });
        // Kata cannot create writable mounts under the read-only workspace,
        // and a subPath gets a separate guest filesystem rather than aliasing
        // the workspace. Live inputs use this disjoint whole-volume alias.
        mounts.push(VolumeMount {
            name: WORKSPACE_VOLUME.to_owned(),
            mount_path: LIVE_WORKSPACE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
        if spec.readonly_inputs {
            mounts.push(VolumeMount {
                name: INPUTS_VOLUME.to_owned(),
                mount_path: LIVE_INPUTS_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            });
        }
        mounts.push(VolumeMount {
            name: SPOOL_VOLUME.to_owned(),
            mount_path: SPOOL_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
    }
    for volume in memory.iter().filter(|volume| volume.write) {
        mounts.push(VolumeMount {
            name: volume.name.clone(),
            mount_path: volume.dir.clone(),
            // The sidecar diffs a writable mount against its baseline, syncs
            // it back, and writes into it what other writers recorded since;
            // a read-access store never syncs, so the sidecar does not mount
            // it at all (§11c.3).
            read_only: Some(false),
            ..VolumeMount::default()
        });
    }
    // The mounted claims, at the paths and with the access the agent has
    // (§11c.4): a tool call's `$file` or `$out` may name a file there, and
    // the sidecar is what reads or writes it (§9.6).
    mounts.extend(spec.mounts.iter().map(claim_mount));
    // The sidecar continues the task's trace on every proxied call (§15.4):
    // the root span the agent also gets, and where to export, if anywhere.
    // `DAIMYO_MOUNTS` names the claims mounted above.
    let vars: Vec<EnvVar> = [
        (env::TRACEPARENT, spec.env.get(env::TRACEPARENT).cloned()),
        (env::OTLP_TRACES_ENDPOINT, cfg.otlp_traces_endpoint.clone()),
        (env::MOUNTS, daimyo_types::mounts::mounts_json(&spec.mounts)),
        (
            LIVE_INPUTS_DIR_ENV,
            (spec.workspace_readonly_in_sidecar && spec.readonly_inputs)
                .then(|| LIVE_INPUTS_MOUNT.to_owned()),
        ),
    ]
    .into_iter()
    .filter_map(|(name, value)| {
        value.map(|value| EnvVar {
            name: name.to_owned(),
            value: Some(value),
            value_from: None,
        })
    })
    .collect();
    Container {
        name: SIDECAR_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        env: (!vars.is_empty()).then_some(vars),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        // Native sidecar: an init container that stays up for the pod's life (§22).
        restart_policy: Some("Always".to_owned()),
        ports: Some(vec![container_port(
            daimyo_types::contract::ports::READINESS,
        )]),
        // Exec, not httpGet: kubelet httpGet targets the pod IP, which the
        // loopback-only sidecar never answers. `daimyo-sidecar probe` GETs
        // http://127.0.0.1:15000/readyz from inside the pod.
        startup_probe: Some(exec_startup_probe(sidecar_argv(&["probe"]))),
        readiness_probe: Some(exec_probe(sidecar_argv(&["probe"]))),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(small_resources()),
        ..Container::default()
    }
}

/// Combined init container running workspace/journal restore, memory fetch (in
/// parallel), and turn file inputs inside a single Kata container lifecycle.
fn bootstrap(
    cfg: &KataConfig,
    image: &str,
    spec: &LaunchSpec,
    memory: &[MemoryVolume],
) -> Container {
    let mut args = vec!["bootstrap".to_owned()];
    let mut mounts = Vec::new();
    let needs_workspace = spec.restore.is_some() || spec.journal_restore.is_some();
    let needs_spool = spec.restore.is_some() || spec.journal_restore.is_some();
    if let Some(url) = &spec.restore {
        args.push("--restore-url".to_owned());
        args.push(url.as_str().to_owned());
    }
    if let Some(journal) = &spec.journal_restore {
        args.push("--journal-manifest".to_owned());
        args.push(journal.manifest.as_str().to_owned());
        for url in &journal.objects {
            args.push("--journal-object".to_owned());
            args.push(url.as_str().to_owned());
        }
    }
    if needs_workspace {
        args.push("--workspace-dir".to_owned());
        args.push(WORKSPACE_MOUNT.to_owned());
        mounts.push(VolumeMount {
            name: WORKSPACE_VOLUME.to_owned(),
            mount_path: WORKSPACE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
    }
    if needs_spool {
        mounts.push(VolumeMount {
            name: SPOOL_VOLUME.to_owned(),
            mount_path: SPOOL_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
    }
    let mut uses_fetch_volume = false;
    if let Some(list) = &spec.memory_fetch {
        let [flag, value] = bootstrap_list_argument("--memory", list, MEMORY_LIST_KEY);
        if list.len() > MAX_LIST_ARG_BYTES {
            uses_fetch_volume = true;
        }
        args.push(flag);
        args.push(value);
        args.push("--memory-dir".to_owned());
        args.push(MEMORY_ROOT.to_owned());
        for volume in memory {
            mounts.push(VolumeMount {
                name: volume.name.clone(),
                mount_path: volume.dir.clone(),
                read_only: Some(false),
                ..VolumeMount::default()
            });
        }
    }
    if let Some(list) = &spec.files {
        let [flag, value] = bootstrap_list_argument("--inputs", list, INPUTS_LIST_KEY);
        if list.len() > MAX_LIST_ARG_BYTES {
            uses_fetch_volume = true;
        }
        args.push(flag);
        args.push(value);
        args.push("--inputs-dir".to_owned());
        args.push(INPUTS_MOUNT.to_owned());
        if spec.readonly_inputs {
            mounts.push(VolumeMount {
                name: INPUTS_VOLUME.to_owned(),
                mount_path: INPUTS_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            });
        }
    }
    if uses_fetch_volume {
        mounts.push(fetch_mount());
    }
    let env = needs_spool.then(|| {
        vec![EnvVar {
            name: "DAIMYO_SIDECAR_SPOOL".to_owned(),
            value: Some(SPOOL_MOUNT.to_owned()),
            value_from: None,
        }]
    });
    Container {
        name: BOOTSTRAP_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(sidecar_argv(&args)),
        env,
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

fn bootstrap_list_argument(prefix: &str, list: &str, key: &str) -> [String; 2] {
    if list.len() > MAX_LIST_ARG_BYTES {
        [
            format!("{prefix}-list-file"),
            format!("{FETCH_MOUNT}/{key}"),
        ]
    } else {
        [format!("{prefix}-list"), list.to_owned()]
    }
}

/// Init container that extracts a saved workspace before the agent starts.
///
/// It shares the sidecar image and writes into the workspace emptyDir. The
/// root filesystem stays read-only; the spool holds the download.
fn restore(cfg: &KataConfig, image: &str, spec: &LaunchSpec) -> Container {
    let url = spec
        .restore
        .as_ref()
        .map(|url| url.as_str().to_owned())
        .unwrap_or_default();
    Container {
        name: RESTORE_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(sidecar_argv(&[
            "restore",
            "--url",
            url.as_str(),
            "--dir",
            WORKSPACE_MOUNT,
        ])),
        env: Some(vec![EnvVar {
            name: "DAIMYO_SIDECAR_SPOOL".to_owned(),
            value: Some(SPOOL_MOUNT.to_owned()),
            value_from: None,
        }]),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(vec![
            VolumeMount {
                name: WORKSPACE_VOLUME.to_owned(),
                mount_path: WORKSPACE_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: SPOOL_VOLUME.to_owned(),
                mount_path: SPOOL_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
        ]),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

/// Init container that fetches the mounted memory stores' documents before
/// the agent starts (§11c.3).
///
/// It shares the sidecar image and writes into the stores' emptyDirs. The
/// list is the JSON the engine presigned at launch: one `{"url", "path"}`
/// per document, its path relative to `/memory`, so the container needs no
/// credential of its own and cannot reach outside the URLs it was handed.
/// A list too long for an argument is mounted as a file ([`list_argument`]).
/// Every store mounts read/write here, including a read-access one: the
/// access guards what the agent may change, not what is fetched.
fn fetch_memory(
    cfg: &KataConfig,
    image: &str,
    spec: &LaunchSpec,
    memory: &[MemoryVolume],
) -> Container {
    let list = spec.memory_fetch.clone().unwrap_or_default();
    let [flag, value] = list_argument(&list, MEMORY_LIST_KEY);
    let mut mounts: Vec<VolumeMount> = memory
        .iter()
        .map(|volume| VolumeMount {
            name: volume.name.clone(),
            mount_path: volume.dir.clone(),
            read_only: Some(false),
            ..VolumeMount::default()
        })
        .collect();
    if list.len() > MAX_LIST_ARG_BYTES {
        mounts.push(fetch_mount());
    }
    Container {
        name: MEMORY_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(sidecar_argv(&[
            "inputs",
            flag.as_str(),
            value.as_str(),
            "--dir",
            MEMORY_ROOT,
        ])),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

/// Init container that replays a journal chain before the agent starts (§8.7).
///
/// It shares the sidecar image and writes into the workspace emptyDir; the
/// spool holds each download. The engine presigned one GET for the manifest
/// and one per archive of the chain it names, so the container needs no
/// credential of its own and cannot reach outside the URLs it was handed.
fn restore_journal(
    cfg: &KataConfig,
    image: &str,
    spec: &LaunchSpec,
    journal: &JournalRestore,
) -> Container {
    let mut args = vec![
        "restore-journal".to_owned(),
        "--manifest".to_owned(),
        journal.manifest.as_str().to_owned(),
    ];
    for url in &journal.objects {
        args.push("--object".to_owned());
        args.push(url.as_str().to_owned());
    }
    args.push("--dir".to_owned());
    args.push(WORKSPACE_MOUNT.to_owned());
    Container {
        name: RESTORE_JOURNAL_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(sidecar_argv(&args)),
        env: Some(vec![EnvVar {
            name: "DAIMYO_SIDECAR_SPOOL".to_owned(),
            value: Some(SPOOL_MOUNT.to_owned()),
            value_from: None,
        }]),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(vec![
            VolumeMount {
                name: WORKSPACE_VOLUME.to_owned(),
                mount_path: WORKSPACE_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: SPOOL_VOLUME.to_owned(),
                mount_path: SPOOL_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
        ]),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

/// Init container that fetches a task's file inputs before the agent starts
/// (§11c.2).
///
/// It shares the sidecar image and writes into the workspace emptyDir under
/// `inputs/`. The list is the JSON the engine presigned at launch: one
/// `{"url", "path"}` per object, so the container needs no credential of its
/// own and cannot reach outside the URLs it was handed. A list too long for
/// an argument is mounted as a file ([`list_argument`]).
fn fetch_inputs(cfg: &KataConfig, image: &str, spec: &LaunchSpec) -> Container {
    let list = spec.files.clone().unwrap_or_default();
    let [flag, value] = list_argument(&list, INPUTS_LIST_KEY);
    let mut mounts = vec![if spec.readonly_inputs {
        VolumeMount {
            name: INPUTS_VOLUME.to_owned(),
            mount_path: INPUTS_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        }
    } else {
        VolumeMount {
            name: WORKSPACE_VOLUME.to_owned(),
            mount_path: WORKSPACE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        }
    }];
    if list.len() > MAX_LIST_ARG_BYTES {
        mounts.push(fetch_mount());
    }
    Container {
        name: INPUTS_CONTAINER.to_owned(),
        image: Some(image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(sidecar_argv(&[
            "inputs",
            flag.as_str(),
            value.as_str(),
            "--dir",
            INPUTS_MOUNT,
        ])),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

/// Init container that copies the static `nix` binary + CA bundle into
/// `/opt/daimyo/nix` and initializes the writable single-user `/nix` store
/// under uid/gid 65534 before the agent container starts.
fn install_nix(cfg: &KataConfig, spec: &LaunchSpec, nix: &NixConfig) -> Container {
    Container {
        name: INSTALL_NIX_CONTAINER.to_owned(),
        image: Some(nix.image.clone()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(vec![INSTALL_NIX_BIN.to_owned()]),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(vec![
            VolumeMount {
                name: NIX_BIN_VOLUME.to_owned(),
                mount_path: NIX_OPT_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: NIX_STORE_VOLUME.to_owned(),
                mount_path: NIX_STORE_MOUNT.to_owned(),
                read_only: Some(false),
                ..VolumeMount::default()
            },
        ]),
        resources: Some(init_resources(&spec.resources)),
        ..Container::default()
    }
}

fn agent(spec: &LaunchSpec, cfg: &KataConfig, memory: &[MemoryVolume]) -> Container {
    let kubernetes = has_kubernetes_grant(spec);
    let has_nix = cfg.nix.is_some();
    let mut env: Vec<EnvVar> = spec
        .env
        .iter()
        .filter(|(name, _)| {
            let key = name.as_str();
            if kubernetes && key == env::KUBECONFIG {
                return false;
            }
            if has_nix && matches!(key, "NIX_CONF_DIR" | "NIX_REMOTE" | "PATH") {
                return false;
            }
            true
        })
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: Some(value.clone()),
            // Literal values only: a `valueFrom` could smuggle the grants Secret in.
            value_from: None,
        })
        .collect();
    if kubernetes {
        env.push(EnvVar {
            name: env::KUBECONFIG.to_owned(),
            value: Some(KUBECONFIG_PATH.to_owned()),
            value_from: None,
        });
    }
    if has_nix {
        env.push(EnvVar {
            name: "NIX_CONF_DIR".to_owned(),
            value: Some(NIX_CONFIG_MOUNT.to_owned()),
            value_from: None,
        });
        env.push(EnvVar {
            name: "NIX_REMOTE".to_owned(),
            value: Some("local".to_owned()),
            value_from: None,
        });
        if !spec.env.contains_key("NIX_SSL_CERT_FILE") {
            env.push(EnvVar {
                name: "NIX_SSL_CERT_FILE".to_owned(),
                value: Some(NIX_SSL_CERT_FILE.to_owned()),
                value_from: None,
            });
        }
        env.push(EnvVar {
            name: "PATH".to_owned(),
            value: Some(path_with_nix(spec.env.get("PATH").map(String::as_str))),
            value_from: None,
        });
    }
    let mut mounts = vec![
        VolumeMount {
            name: CONFIG_VOLUME.to_owned(),
            mount_path: CONFIG_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        },
        VolumeMount {
            name: WORKSPACE_VOLUME.to_owned(),
            mount_path: WORKSPACE_MOUNT.to_owned(),
            ..VolumeMount::default()
        },
    ];
    if spec.readonly_inputs {
        // Dedicated inputs volume mounted strictly read-only in the workload
        // container so only trusted staging containers can populate it (§8.6).
        mounts.push(VolumeMount {
            name: INPUTS_VOLUME.to_owned(),
            mount_path: INPUTS_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        });
    }
    if kubernetes {
        mounts.push(VolumeMount {
            name: CONFIG_VOLUME.to_owned(),
            mount_path: KUBECONFIG_PATH.to_owned(),
            sub_path: Some(KUBECONFIG_KEY.to_owned()),
            read_only: Some(true),
            ..VolumeMount::default()
        });
    }
    if has_nix {
        mounts.push(VolumeMount {
            name: NIX_BIN_VOLUME.to_owned(),
            mount_path: NIX_OPT_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        });
        mounts.push(VolumeMount {
            name: NIX_STORE_VOLUME.to_owned(),
            mount_path: NIX_STORE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
        mounts.push(VolumeMount {
            name: NIX_CONFIG_VOLUME.to_owned(),
            mount_path: NIX_CONFIG_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        });
    }
    for volume in memory {
        mounts.push(VolumeMount {
            name: volume.name.clone(),
            mount_path: volume.dir.clone(),
            // A read-access store stays read-only for the agent (§11c.3).
            read_only: Some(!volume.write),
            ..VolumeMount::default()
        });
    }
    // Outside `/workspace`, so the journal and the snapshot never walk a
    // claim (§11c.4).
    mounts.extend(spec.mounts.iter().map(claim_mount));
    Container {
        name: AGENT_CONTAINER.to_owned(),
        image: Some(spec.image.clone()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        env: Some(env),
        ports: Some(vec![container_port(cfg.agent_port)]),
        readiness_probe: Some(http_probe("/readyz", cfg.agent_port)),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(ResourceRequirements {
            // Each request defaults to its limit, so a Resources without
            // `requests` renders the same pod as before.
            requests: Some(quantities(
                spec.resources.cpu_request(),
                spec.resources.memory_request(),
            )),
            limits: Some(quantities(&spec.resources.cpu, &spec.resources.memory)),
            ..ResourceRequirements::default()
        }),
        ..Container::default()
    }
}

fn container_port(port: u16) -> k8s_openapi::api::core::v1::ContainerPort {
    k8s_openapi::api::core::v1::ContainerPort {
        container_port: i32::from(port),
        protocol: Some("TCP".to_owned()),
        ..Default::default()
    }
}

fn http_probe(path: &str, port: u16) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some(path.to_owned()),
            port: IntOrString::Int(i32::from(port)),
            scheme: Some("HTTP".to_owned()),
            ..HTTPGetAction::default()
        }),
        period_seconds: Some(1),
        timeout_seconds: Some(1),
        failure_threshold: Some(3),
        ..Probe::default()
    }
}

/// An exec readiness probe running `command` inside the container.
fn exec_probe(command: Vec<String>) -> Probe {
    Probe {
        exec: Some(ExecAction {
            command: Some(command),
        }),
        period_seconds: Some(1),
        timeout_seconds: Some(1),
        failure_threshold: Some(3),
        ..Probe::default()
    }
}

/// An exec startup probe running `command` every second until the native
/// sidecar finishes binding its loopback listeners.
fn exec_startup_probe(command: Vec<String>) -> Probe {
    Probe {
        exec: Some(ExecAction {
            command: Some(command),
        }),
        period_seconds: Some(1),
        timeout_seconds: Some(1),
        failure_threshold: Some(30),
        ..Probe::default()
    }
}

/// The restricted profile: no root, no privilege escalation, no capabilities,
/// read-only root filesystem. Snapshot and restore write only to mounted emptyDirs.
fn restricted_security_context() -> SecurityContext {
    SecurityContext {
        allow_privilege_escalation: Some(false),
        privileged: Some(false),
        read_only_root_filesystem: Some(true),
        run_as_non_root: Some(true),
        run_as_user: Some(RUN_AS),
        run_as_group: Some(RUN_AS),
        capabilities: Some(Capabilities {
            drop: Some(vec!["ALL".to_owned()]),
            ..Capabilities::default()
        }),
        seccomp_profile: Some(runtime_default()),
        ..SecurityContext::default()
    }
}

fn runtime_default() -> SeccompProfile {
    SeccompProfile {
        type_: "RuntimeDefault".to_owned(),
        ..SeccompProfile::default()
    }
}

/// Resources for the sidecar and the sidecar-image init steps.
///
/// They reserve 50m but may burst to 500m. Under Kata the pod's host cgroup
/// quota is the sum of its containers' CPU limits and the micro-VM boots
/// inside it, so a 50m limit throttled every task's start by seconds (the
/// sidecar alone took 5.5 s to log its first line). 500m keeps 20 small tasks
/// (250m agents) within an org's `limits.cpu` quota of 16.
///
/// Memory reserves 64Mi and may grow to 256Mi: a long Cicada writer session
/// (large model requests through the proxy) held the sidecar at 57Mi and a
/// 64Mi limit killed it every few minutes (exit 137).
fn small_resources() -> ResourceRequirements {
    ResourceRequirements {
        requests: Some(quantities("50m", "64Mi")),
        limits: Some(quantities("500m", "256Mi")),
        ..ResourceRequirements::default()
    }
}

/// Resources for one-shot init containers (`bootstrap`, `restore-*`,
/// `fetch-*`, `install-nix`).
///
/// Kubernetes computes a Pod's effective quota/scheduling envelope as
/// `max(sum(app + sidecar), max(regular_init))`. Giving one-shot init
/// containers the agent container's own CPU and memory limits (floored at the
/// sidecar's `500m`/`256Mi`) unlocks multi-core zstd decompression and tar
/// extraction while consuming **zero** additional org `ResourceQuota`.
fn init_resources(agent: &Resources) -> ResourceRequirements {
    let cpu_limit = max_cpu_quantity(&agent.cpu, "500m");
    let mem_limit = max_mem_quantity(&agent.memory, "256Mi");
    ResourceRequirements {
        requests: Some(quantities("50m", "64Mi")),
        limits: Some(quantities(cpu_limit, mem_limit)),
        ..ResourceRequirements::default()
    }
}

fn max_cpu_quantity<'a>(candidate: &'a str, floor: &'a str) -> &'a str {
    match (parse_cpu_millis(candidate), parse_cpu_millis(floor)) {
        (Some(c), Some(f)) if c >= f => candidate,
        _ => floor,
    }
}

/// Returns the larger of two Kubernetes memory/storage quantities (`floor` on
/// parse ambiguity).
pub fn max_storage_quantity<'a>(candidate: &'a str, floor: &'a str) -> &'a str {
    max_mem_quantity(candidate, floor)
}

fn max_mem_quantity<'a>(candidate: &'a str, floor: &'a str) -> &'a str {
    match (parse_mem_bytes(candidate), parse_mem_bytes(floor)) {
        (Some(c), Some(f)) if c >= f => candidate,
        _ => floor,
    }
}

pub(crate) fn parse_cpu_millis(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if let Some(m) = raw.strip_suffix('m') {
        m.parse::<u64>().ok()
    } else if let Ok(whole) = raw.parse::<u64>() {
        whole.checked_mul(1000)
    } else if let Ok(frac) = raw.parse::<f64>() {
        (frac.is_finite() && frac >= 0.0).then_some((frac * 1000.0).round() as u64)
    } else {
        None
    }
}

pub(crate) fn parse_mem_bytes(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let (num, mult): (&str, u64) = if let Some(v) = raw.strip_suffix("Ki") {
        (v, 1024)
    } else if let Some(v) = raw.strip_suffix("Mi") {
        (v, 1024 * 1024)
    } else if let Some(v) = raw.strip_suffix("Gi") {
        (v, 1024 * 1024 * 1024)
    } else if let Some(v) = raw.strip_suffix("Ti") {
        (v, 1024_u64.pow(4))
    } else if let Some(v) = raw.strip_suffix('K') {
        (v, 1_000)
    } else if let Some(v) = raw.strip_suffix('M') {
        (v, 1_000_000)
    } else if let Some(v) = raw.strip_suffix('G') {
        (v, 1_000_000_000)
    } else if let Some(v) = raw.strip_suffix('T') {
        (v, 1_000_000_000_000)
    } else {
        (raw, 1)
    };
    if let Ok(whole) = num.parse::<u64>() {
        whole.checked_mul(mult)
    } else if let Ok(frac) = num.parse::<f64>() {
        (frac.is_finite() && frac >= 0.0).then_some((frac * mult as f64).round() as u64)
    } else {
        None
    }
}

fn quantities(cpu: &str, memory: &str) -> BTreeMap<String, Quantity> {
    BTreeMap::from([
        ("cpu".to_owned(), Quantity(cpu.to_owned())),
        ("memory".to_owned(), Quantity(memory.to_owned())),
    ])
}

fn grants_volume(spec: &LaunchSpec) -> Volume {
    Volume {
        name: GRANTS_VOLUME.to_owned(),
        secret: Some(SecretVolumeSource {
            secret_name: Some(object_name(&spec.target.workload, "-grants")),
            items: Some(vec![KeyToPath {
                key: GRANTS_KEY.to_owned(),
                path: GRANTS_KEY.to_owned(),
                ..KeyToPath::default()
            }]),
            ..SecretVolumeSource::default()
        }),
        ..Volume::default()
    }
}

fn config_volume(spec: &LaunchSpec) -> Volume {
    let mut items = vec![KeyToPath {
        key: CONFIG_KEY.to_owned(),
        path: CONFIG_KEY.to_owned(),
        ..KeyToPath::default()
    }];
    if has_kubernetes_grant(spec) {
        items.push(KeyToPath {
            key: KUBECONFIG_KEY.to_owned(),
            path: KUBECONFIG_KEY.to_owned(),
            ..KeyToPath::default()
        });
    }
    Volume {
        name: CONFIG_VOLUME.to_owned(),
        config_map: Some(ConfigMapVolumeSource {
            name: object_name(&spec.target.workload, "-config"),
            items: Some(items),
            ..ConfigMapVolumeSource::default()
        }),
        ..Volume::default()
    }
}

fn workspace_volume(spec: &LaunchSpec) -> Volume {
    match &spec.workspace {
        WorkspaceVolume::EmptyDir => Volume {
            name: WORKSPACE_VOLUME.to_owned(),
            empty_dir: Some(EmptyDirVolumeSource {
                size_limit: Some(Quantity(spec.resources.workspace.clone())),
                ..EmptyDirVolumeSource::default()
            }),
            ..Volume::default()
        },
        WorkspaceVolume::Pvc { claim_name, .. } => Volume {
            name: WORKSPACE_VOLUME.to_owned(),
            persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                claim_name: claim_name.clone(),
                read_only: Some(false),
            }),
            ..Volume::default()
        },
    }
}

/// Dedicated emptyDir for `/workspace/inputs`: writable only in trusted
/// staging containers (`fetch-inputs`, `bootstrap`, and `daimyo-sidecar` at
/// `/live-inputs`), mounted read-only in the workload `agent` container (§8.6).
fn inputs_volume() -> Volume {
    Volume {
        name: INPUTS_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(INPUTS_VOLUME_SIZE.to_owned())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// Builds the labels shared by a workload's persistent workspace objects.
pub(crate) fn target_labels(target: &LaunchTarget) -> BTreeMap<String, String> {
    BTreeMap::from([
        (LABEL_ORG.to_owned(), target.org.to_string()),
        (LABEL_PROJECT.to_owned(), target.project.to_string()),
        (LABEL_AGENT.to_owned(), target.agent.to_string()),
        (LABEL_TASK.to_owned(), target.workload.to_string()),
    ])
}

/// Builds a persistent block `PersistentVolumeClaim` for a session's
/// `/workspace`, optionally thin-cloning from `from_snapshot`.
pub(crate) fn workspace_pvc(
    namespace: &str,
    target: &LaunchTarget,
    pvc_name: &str,
    storage_class: &str,
    size: &str,
    from_snapshot: Option<&str>,
) -> PersistentVolumeClaim {
    let data_source = from_snapshot.map(|snapshot| TypedLocalObjectReference {
        api_group: Some("snapshot.storage.k8s.io".to_owned()),
        kind: "VolumeSnapshot".to_owned(),
        name: snapshot.to_owned(),
    });
    PersistentVolumeClaim {
        metadata: ObjectMeta {
            name: Some(pvc_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(target_labels(target)),
            ..ObjectMeta::default()
        },
        spec: Some(PersistentVolumeClaimSpec {
            access_modes: Some(vec!["ReadWriteOnce".to_owned()]),
            storage_class_name: (!storage_class.is_empty()).then(|| storage_class.to_owned()),
            data_source,
            resources: Some(VolumeResourceRequirements {
                requests: Some(BTreeMap::from([(
                    "storage".to_owned(),
                    Quantity(size.to_owned()),
                )])),
                ..VolumeResourceRequirements::default()
            }),
            ..PersistentVolumeClaimSpec::default()
        }),
        ..PersistentVolumeClaim::default()
    }
}

/// Builds a CSI `VolumeSnapshot` (`snapshot.storage.k8s.io/v1`) of `pvc_name`.
pub(crate) fn workspace_snapshot(
    namespace: &str,
    target: &LaunchTarget,
    pvc_name: &str,
    snapshot_name: &str,
    snapshot_class: &str,
) -> DynamicObject {
    let mut spec = serde_json::json!({
        "source": {
            "persistentVolumeClaimName": pvc_name,
        },
    });
    if !snapshot_class.is_empty() {
        spec["volumeSnapshotClassName"] = serde_json::Value::String(snapshot_class.to_owned());
    }
    serde_json::from_value(serde_json::json!({
        "apiVersion": "snapshot.storage.k8s.io/v1",
        "kind": "VolumeSnapshot",
        "metadata": {
            "name": snapshot_name,
            "namespace": namespace,
            "labels": target_labels(target),
        },
        "spec": spec,
    }))
    .expect("static VolumeSnapshot manifest deserializes")
}

/// In-memory emptyDir holding the live copy of the grants file. Only the
/// sidecar mounts it; `medium: Memory` keeps the credentials off any disk.
fn grants_live_volume() -> Volume {
    Volume {
        name: GRANTS_LIVE_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            medium: Some("Memory".to_owned()),
            size_limit: Some(Quantity(GRANTS_LIVE_SIZE.to_owned())),
        }),
        ..Volume::default()
    }
}

/// EmptyDir holding the static `nix` binary and CA bundle copied by `install-nix`.
fn nix_bin_volume() -> Volume {
    Volume {
        name: NIX_BIN_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(NIX_BIN_SIZE.to_owned())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// Writable emptyDir mounted at `/nix`, outside `/workspace` so the session
/// journal never captures the Nix store.
fn nix_store_volume(nix: &NixConfig) -> Volume {
    let limit = if nix.store_size_limit.trim().is_empty() {
        DEFAULT_NIX_STORE_SIZE_LIMIT.to_owned()
    } else {
        nix.store_size_limit.clone()
    };
    Volume {
        name: NIX_STORE_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(limit)),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// Read-only ConfigMap volume projecting `nix.conf` from the per-task ConfigMap
/// into `/etc/nix`.
fn nix_config_volume(spec: &LaunchSpec) -> Volume {
    Volume {
        name: NIX_CONFIG_VOLUME.to_owned(),
        config_map: Some(ConfigMapVolumeSource {
            name: object_name(&spec.target.workload, "-config"),
            items: Some(vec![KeyToPath {
                key: NIX_CONFIG_KEY.to_owned(),
                path: NIX_CONFIG_KEY.to_owned(),
                ..KeyToPath::default()
            }]),
            ..ConfigMapVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// EmptyDir the sidecar spools a snapshot into. Unsized: the 5 GiB cap is
/// enforced by the sidecar before the upload, and the workspace volume already
/// bounds the tree being archived.
fn spool_volume() -> Volume {
    Volume {
        name: SPOOL_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource::default()),
        ..Volume::default()
    }
}

/// The volume of one mounted claim (§11c.4): a PersistentVolumeClaim of the
/// pod's own namespace, which the cluster operator created. The volume is
/// read-only when the mount is, so no container of the pod can write it.
fn claim_volume(mount: &daimyo_types::mounts::AgentMount) -> Volume {
    Volume {
        name: mount.volume_name(),
        persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
            claim_name: mount.claim.clone(),
            read_only: Some(mount.read_only),
        }),
        ..Volume::default()
    }
}

/// Where a container sees one mounted claim: `/mnt/<name>`, read-only
/// unless the mount says otherwise (§11c.4).
fn claim_mount(mount: &daimyo_types::mounts::AgentMount) -> VolumeMount {
    VolumeMount {
        name: mount.volume_name(),
        mount_path: mount.path(),
        sub_path: mount.sub_path.clone(),
        read_only: Some(mount.read_only),
        ..VolumeMount::default()
    }
}

/// One mounted memory store as the pod's containers see it (§11c.3).
struct MemoryVolume {
    /// The volume's derived DNS-1123 name.
    name: String,
    /// Where the store is mounted, `/memory/<store>`.
    dir: String,
    /// Whether the agent container writes the mount.
    write: bool,
}

/// The memory volumes of a launch, one per mount in the grants file
/// (§11c.3): `spec.grants.memory.mounts` is the single source of truth for
/// which stores the pod carries and how the agent may use them.
fn memory_volumes(spec: &LaunchSpec) -> Vec<MemoryVolume> {
    let Some(memory) = spec.grants.memory.as_ref() else {
        return Vec::new();
    };
    memory
        .mounts
        .iter()
        .map(|mount| MemoryVolume {
            name: memory_volume_name(&mount.store),
            dir: mount.dir.clone(),
            write: mount.access.is_write(),
        })
        .collect()
}

/// The volume name of one mounted store (§11c.3).
///
/// Kubernetes volume names are DNS-1123 labels of at most 63 characters, but
/// a store name may already be 63 characters long, so the name is derived:
/// `mem-`, the store truncated to 51 characters, a `-` and the first four
/// hex digits of the store name's sha256. Store names are validated
/// `[a-z0-9-]` starting and ending alphanumeric
/// ([`daimyo_types::memory::validate_store`]), so the result is always a
/// valid label ending in a hex digit; it depends on the store name alone, so
/// a relaunch names the volume the same, and the checksum keeps two stores
/// that share the kept prefix apart.
pub(crate) fn memory_volume_name(store: &str) -> String {
    let digest = Sha256::digest(store.as_bytes());
    let head: String = store.chars().take(MEMORY_VOLUME_STORE_CHARS).collect();
    format!(
        "{MEMORY_VOLUME_PREFIX}{head}-{:02x}{:02x}",
        digest[0], digest[1]
    )
}

/// The emptyDir holding one fetched memory store (§11c.3), capped at
/// [`MEMORY_VOLUME_SIZE`].
fn memory_volume(volume: &MemoryVolume) -> Volume {
    Volume {
        name: volume.name.clone(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(MEMORY_VOLUME_SIZE.to_owned())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}
