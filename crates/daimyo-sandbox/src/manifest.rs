//! The pod one sandbox is made of (§10.1).

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, LocalObjectReference, Pod, PodSecurityContext,
    PodSpec, ResourceRequirements, SeccompProfile, SecurityContext, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use daimyo_types::crd::Resources;
use daimyo_types::ids::OrgName;
use daimyo_types::nix::{self, NixConfig};

use crate::service::SandboxConfig;

/// Label carrying the org name.
pub const LABEL_ORG: &str = "daimyo.shdr.ch/org";
/// Label carrying the sandbox id.
pub const LABEL_SANDBOX: &str = "daimyo.shdr.ch/sandbox";
/// Label carrying the SandboxClass name (used by per-class network policies).
pub const LABEL_SANDBOX_CLASS: &str = "daimyo.shdr.ch/sandbox-class";
/// Sentinel value for `LABEL_SANDBOX` placed on pre-warmed `SandboxWarmPool`
/// pods so `daimyo-sandbox-egress-deny` matches them before claim while the
/// orphan reaper leaves idle warm-pool pods untouched.
pub const WARMPOOL_SENTINEL: &str = "warmpool";
/// Label carrying the owning task id, present only for task-owned sandboxes.
pub const LABEL_OWNER_TASK: &str = "daimyo.shdr.ch/owner-task";

/// The single container of a sandbox pod.
pub const CONTAINER: &str = "sandbox";

/// Where the guest sees its scratch volume.
pub const WORKSPACE_MOUNT: &str = "/workspace";
/// The scratch volume's name.
const WORKSPACE_VOLUME: &str = "workspace";

/// uid/gid the container runs as; matches the image's non-root user.
const RUN_AS: i64 = 10001;

/// The pod name for a sandbox: `sandbox-<id>`, lowercased to fit a DNS label.
///
/// Sandbox ids are ULIDs, whose canonical rendering is upper-case Crockford
/// base32; Kubernetes pod names are lower-case RFC 1123 subdomains.
pub fn pod_name(id: &str) -> String {
    format!("sandbox-{}", id.to_lowercase())
}

/// Everything the manifest needs beyond the service config.
pub struct PodRequest<'a> {
    /// Owning org.
    pub org: &'a OrgName,
    /// Sandbox id.
    pub id: &'a str,
    /// SandboxClass name.
    pub class: &'a str,
    /// The class image, by digest.
    pub image: &'a str,
    /// CPU, memory and workspace size from the class.
    pub resources: &'a Resources,
    /// The sandbox's TTL in seconds, used as `activeDeadlineSeconds`.
    pub ttl_seconds: i64,
    /// The owning task id, when the owner is a task.
    pub owner_task: Option<&'a str>,
    /// Optional non-secret static environment variables from `SandboxClassSpec.env`.
    pub env: &'a BTreeMap<String, String>,
    /// `SandboxClassSpec.nix`: the class opted in to the server's Nix runtime.
    pub nix: bool,
}

/// Environment variable naming the Nix binary directory on a Nix sandbox
/// whose class leaves `PATH` to the image: every exec appends it to the
/// image's own `PATH` (see `exec::build_command`), which a container-level
/// `PATH` would otherwise replace.
pub const NIX_BIN_ENV: &str = "DAIMYO_NIX_BIN";

/// Env var the `install-nix` init container of a sandbox reads `nix.conf` from.
const NIX_CONF_ENV: &str = "DAIMYO_NIX_CONF";
/// Size cap of the emptyDir holding a sandbox's `nix.conf`.
const NIX_CONFIG_SIZE: &str = "1Mi";

/// Builds the sandbox pod (§10.1): the class image, `sleep infinity`, no
/// service-account token, no credentials, `runtimeClassName` from config and
/// `activeDeadlineSeconds` equal to the TTL.
///
/// A class with `nix: true` on a server with `[nix]` configured also gets the
/// launcher's static Nix runtime (`daimyo_types::nix`): an `install-nix` init
/// container, a writable `/nix` store outside `/workspace` owned by the
/// sandbox uid, `/etc/nix/nix.conf` and the Nix environment.
pub fn sandbox_pod(req: &PodRequest<'_>, cfg: &SandboxConfig) -> Pod {
    let nix_cfg = cfg.nix.as_ref().filter(|_| req.nix);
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
    Pod {
        metadata: ObjectMeta {
            name: Some(pod_name(req.id)),
            namespace: Some(daimyo_types::crd::tasks_namespace(req.org)),
            labels: Some(labels(req)),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
            runtime_class_name: Some(cfg.runtime_class.clone()),
            priority_class_name: (!cfg.priority_class.is_empty())
                .then(|| cfg.priority_class.clone()),
            restart_policy: Some("Never".to_owned()),
            automount_service_account_token: Some(false),
            active_deadline_seconds: Some(req.ttl_seconds.max(1)),
            // No service account at all: a sandbox never holds credentials (§10.1).
            service_account_name: Some("".to_owned()),
            image_pull_secrets: pull_secrets,
            security_context: Some(pod_security_context()),
            init_containers: nix_cfg.map(|nix_cfg| vec![install_nix(req, cfg, nix_cfg)]),
            containers: vec![container(req, cfg, nix_cfg.is_some())],
            volumes: Some(volumes(req.resources, nix_cfg)),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

/// Builds the standard Daimyo labels attached to a sandbox Pod or `SandboxClaim`.
pub fn sandbox_labels(
    org: &OrgName,
    id: &str,
    class: &str,
    owner_task: Option<&str>,
) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::from([
        (LABEL_ORG.to_owned(), org.to_string()),
        (LABEL_SANDBOX.to_owned(), id.to_owned()),
        (LABEL_SANDBOX_CLASS.to_owned(), class.to_owned()),
    ]);
    if let Some(task) = owner_task {
        labels.insert(LABEL_OWNER_TASK.to_owned(), task.to_owned());
    }
    labels
}

fn labels(req: &PodRequest<'_>) -> BTreeMap<String, String> {
    sandbox_labels(req.org, req.id, req.class, req.owner_task)
}

fn pod_security_context() -> PodSecurityContext {
    PodSecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(RUN_AS),
        run_as_group: Some(RUN_AS),
        fs_group: Some(RUN_AS),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".to_owned(),
            ..SeccompProfile::default()
        }),
        ..PodSecurityContext::default()
    }
}

fn container(req: &PodRequest<'_>, cfg: &SandboxConfig, has_nix: bool) -> Container {
    let mut env: Vec<EnvVar> = req
        .env
        .iter()
        .filter(|(name, _)| !(has_nix && nix::is_managed_env(name)))
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: Some(value.clone()),
            ..EnvVar::default()
        })
        .collect();
    let mut mounts = vec![VolumeMount {
        name: WORKSPACE_VOLUME.to_owned(),
        mount_path: WORKSPACE_MOUNT.to_owned(),
        ..VolumeMount::default()
    }];
    if has_nix {
        // No default `PATH`: unlike an agent image, a sandbox image's own
        // `PATH` is unknown here and must survive, so execs append the Nix
        // directory to it instead (`NIX_BIN_ENV`).
        let nix_env = nix::runtime_env(req.env, None);
        if !nix_env.iter().any(|var| var.name == "PATH") {
            env.push(EnvVar {
                name: NIX_BIN_ENV.to_owned(),
                value: Some(nix::NIX_BIN_PATH.to_owned()),
                ..EnvVar::default()
            });
        }
        env.extend(nix_env);
        mounts.extend(nix::runtime_mounts());
    }
    Container {
        name: CONTAINER.to_owned(),
        image: Some(req.image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(vec!["sleep".to_owned(), "infinity".to_owned()]),
        env: (!env.is_empty()).then_some(env),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: Some(resources(req.resources)),
        ..Container::default()
    }
}

/// The shared `install-nix` init container, run as the sandbox uid so the
/// `/nix` store it initializes is writable by the sandbox, extended to write
/// `nix.conf` into the `nix-config` emptyDir: a sandbox has no per-pod
/// ConfigMap to project it from, as a task pod does.
fn install_nix(req: &PodRequest<'_>, cfg: &SandboxConfig, nix_cfg: &NixConfig) -> Container {
    let mut install = nix::install_container(
        nix_cfg,
        &cfg.image_pull_policy,
        restricted_security_context(),
        // An init container's resources count as max(init, app), not on top:
        // the class's own resources cost no extra quota.
        resources(req.resources),
    );
    install.command = Some(vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "{} && printf '%s' \"${NIX_CONF_ENV}\" > {}/{}",
            nix::INSTALL_NIX_BIN,
            nix::NIX_CONFIG_MOUNT,
            nix::NIX_CONFIG_KEY,
        ),
    ]);
    install.env = Some(vec![EnvVar {
        name: NIX_CONF_ENV.to_owned(),
        value: Some(nix::render_nix_conf(nix_cfg)),
        ..EnvVar::default()
    }]);
    install
        .volume_mounts
        .get_or_insert_with(Vec::new)
        .push(VolumeMount {
            name: nix::NIX_CONFIG_VOLUME.to_owned(),
            mount_path: nix::NIX_CONFIG_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        });
    install
}

fn resources(resources: &Resources) -> ResourceRequirements {
    ResourceRequirements {
        requests: Some(quantities(
            resources.cpu_request(),
            resources.memory_request(),
        )),
        limits: Some(quantities(&resources.cpu, &resources.memory)),
        ..ResourceRequirements::default()
    }
}

fn volumes(resources: &Resources, nix_cfg: Option<&NixConfig>) -> Vec<Volume> {
    let mut volumes = vec![workspace_volume(resources)];
    if let Some(nix_cfg) = nix_cfg {
        volumes.push(nix::bin_volume());
        volumes.push(nix::store_volume(nix_cfg));
        volumes.push(Volume {
            name: nix::NIX_CONFIG_VOLUME.to_owned(),
            empty_dir: Some(EmptyDirVolumeSource {
                size_limit: Some(Quantity(NIX_CONFIG_SIZE.to_owned())),
                ..EmptyDirVolumeSource::default()
            }),
            ..Volume::default()
        });
    }
    volumes
}

/// The restricted profile: non-root, no privilege escalation, no capabilities.
///
/// The root filesystem stays writable: a sandbox installs its own tooling
/// (Playwright browsers, apt packages) the way its operator expects, and the
/// Kata VM is the isolation boundary, not the filesystem mode.
fn restricted_security_context() -> SecurityContext {
    SecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(RUN_AS),
        run_as_group: Some(RUN_AS),
        allow_privilege_escalation: Some(false),
        capabilities: Some(k8s_openapi::api::core::v1::Capabilities {
            drop: Some(vec!["ALL".to_owned()]),
            ..k8s_openapi::api::core::v1::Capabilities::default()
        }),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".to_owned(),
            ..SeccompProfile::default()
        }),
        ..SecurityContext::default()
    }
}

fn quantities(cpu: &str, memory: &str) -> BTreeMap<String, Quantity> {
    BTreeMap::from([
        ("cpu".to_owned(), Quantity(cpu.to_owned())),
        ("memory".to_owned(), Quantity(memory.to_owned())),
    ])
}

fn workspace_volume(resources: &Resources) -> Volume {
    Volume {
        name: WORKSPACE_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(resources.workspace.clone())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}
