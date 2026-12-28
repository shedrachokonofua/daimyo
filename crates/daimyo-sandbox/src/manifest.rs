//! The pod one sandbox is made of (§10.1).

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, LocalObjectReference, Pod, PodSecurityContext,
    PodSpec, ResourceRequirements, SeccompProfile, SecurityContext, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use daimyo_types::crd::{GrantSpec, Resources, SwarmSharedSpec};
use daimyo_types::ids::OrgName;
use daimyo_types::nix::{self, NixConfig};
use daimyo_types::tool_policy::ToolPolicy;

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

/// Label carrying the swarm id on a swarm's swarm pod.
pub const LABEL_SWARM: &str = "daimyo.shdr.ch/swarm";
/// `"true"` on a swarm sandbox pod, beside [`LABEL_SANDBOX`]: the one kind
/// of sandbox a cluster may let reach the git proxy's own port (§10.3).
pub const LABEL_SWARM_SANDBOX: &str = "daimyo.shdr.ch/swarm-sandbox";
/// Where every member container sees `daimyo-exec` (a read-only volume).
pub const EXEC_BIN: &str = "/opt/daimyo/bin/daimyo-exec";
/// The directory of [`EXEC_BIN`].
const EXEC_BIN_DIR: &str = "/opt/daimyo/bin";
/// The volume holding [`EXEC_BIN`].
const EXEC_BIN_VOLUME: &str = "daimyo-exec";
/// Where the exec image (the sidecar image) holds the static `daimyo-exec`.
pub const EXEC_IMAGE_BIN: &str = "/daimyo-exec";
/// Where the exec image (the sidecar image) holds `daimyo-sidecar`.
pub const SIDECAR_IMAGE_BIN: &str = "/daimyo-sidecar";
/// The init container copying `daimyo-exec` into [`EXEC_BIN_VOLUME`].
const INSTALL_EXEC_CONTAINER: &str = "install-exec";
/// Network-namespace peer container in a swarm pod that runs outbound
/// `daimyo-sidecar tunnel` exec sessions so member dev servers on loopback are
/// reachable via Deskplane without installing TLS binaries into slot images.
pub const TUNNEL_CONTAINER: &str = "tunnel";

/// The container of member slot `slot`.
pub fn slot_container(slot: u32) -> String {
    format!("slot-{slot}")
}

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
    /// `SandboxClassSpec.runtimeClassName`; the server's when absent.
    pub runtime_class: Option<&'a str>,
    /// Whether the sandbox or swarm holds a remote browser grant, enabling
    /// [`REMOTE_BROWSER_ENV`] defaults unless overridden by `env`.
    pub remote_browser: bool,
    /// A swarm's swarm pod instead of a single-container sandbox.
    pub swarm_pod: Option<SwarmPodLayout<'a>>,
}

/// The shape of a swarm's swarm pod ([`swarm_pod`]).
#[derive(Clone, Copy, Debug)]
pub struct SwarmPodLayout<'a> {
    /// The swarm the pod serves.
    pub swarm: &'a str,
    /// One container per member that may hold one at once.
    pub containers: u32,
    /// The class's swarm-shared settings.
    pub shared: &'a SwarmSharedSpec,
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
    if let Some(layout) = req.swarm_pod {
        return swarm_pod(req, layout, cfg);
    }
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
            runtime_class_name: Some(runtime_class(req, cfg)),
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

fn runtime_class(req: &PodRequest<'_>, cfg: &SandboxConfig) -> String {
    req.runtime_class
        .filter(|name| !name.is_empty())
        .map_or_else(|| cfg.runtime_class.clone(), str::to_owned)
}

fn pull_secrets(cfg: &SandboxConfig) -> Option<Vec<LocalObjectReference>> {
    (!cfg.image_pull_secrets.is_empty()).then(|| {
        cfg.image_pull_secrets
            .iter()
            .map(|name| LocalObjectReference { name: name.clone() })
            .collect()
    })
}

/// Builds a swarm's swarm pod: one pod per swarm, `layout.containers`
/// containers named [`slot_container`], each the class image with
/// `daimyo-exec init` as its reaping PID 1, the restricted security
/// profile, private work and temporary volumes and no resources of its
/// own. The class's CPU and memory are the pod's (`spec.resources`), so any
/// one container may use all of it; under a statically sized Kata runtime
/// class that is the whole VM.
///
/// An `install-exec` init container copies the static `daimyo-exec` from the
/// exec image into a volume every container mounts read-only, so any class
/// image works. The class's shared caches are emptyDirs mounted read-write
/// in every container; a Nix class shares one `/nix` store.
pub fn swarm_pod(req: &PodRequest<'_>, layout: SwarmPodLayout<'_>, cfg: &SandboxConfig) -> Pod {
    let nix_cfg = cfg.nix.as_ref().filter(|_| req.nix);
    let mut labels = labels(req);
    labels.insert(LABEL_SWARM.to_owned(), layout.swarm.to_owned());
    labels.insert(LABEL_SWARM_SANDBOX.to_owned(), "true".to_owned());
    let mut init = vec![Container {
        name: INSTALL_EXEC_CONTAINER.to_owned(),
        image: Some(cfg.exec_image.clone()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(vec![
            EXEC_IMAGE_BIN.to_owned(),
            "install".to_owned(),
            EXEC_BIN.to_owned(),
        ]),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(vec![VolumeMount {
            name: EXEC_BIN_VOLUME.to_owned(),
            mount_path: EXEC_BIN_DIR.to_owned(),
            ..VolumeMount::default()
        }]),
        ..Container::default()
    }];
    if let Some(nix_cfg) = nix_cfg {
        let mut install = install_nix(req, cfg, nix_cfg);
        // Pod-level resources cover init containers too.
        install.resources = None;
        init.push(install);
    }
    let mut containers: Vec<Container> = (0..layout.containers)
        .map(|slot| slot_spec(req, cfg, layout, slot, nix_cfg.is_some()))
        .collect();
    containers.push(Container {
        name: TUNNEL_CONTAINER.to_owned(),
        image: Some(cfg.exec_image.clone()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(vec![SIDECAR_IMAGE_BIN.to_owned(), "hold".to_owned()]),
        security_context: Some(restricted_security_context()),
        resources: None,
        ..Container::default()
    });
    let mut volumes = vec![Volume {
        name: EXEC_BIN_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity("64Mi".to_owned())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }];
    for (name, _) in (0..layout.containers).flat_map(slot_volumes) {
        volumes.push(Volume {
            name,
            empty_dir: Some(EmptyDirVolumeSource {
                size_limit: Some(Quantity(req.resources.workspace.clone())),
                ..EmptyDirVolumeSource::default()
            }),
            ..Volume::default()
        });
    }
    for cache in &layout.shared.caches {
        volumes.push(Volume {
            name: cache_volume(&cache.name),
            empty_dir: Some(EmptyDirVolumeSource {
                size_limit: Some(Quantity(cache.size.clone())),
                ..EmptyDirVolumeSource::default()
            }),
            ..Volume::default()
        });
    }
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
    Pod {
        metadata: ObjectMeta {
            name: Some(pod_name(req.id)),
            namespace: Some(daimyo_types::crd::tasks_namespace(req.org)),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
            runtime_class_name: Some(runtime_class(req, cfg)),
            priority_class_name: (!cfg.priority_class.is_empty())
                .then(|| cfg.priority_class.clone()),
            // A container whose init dies comes back with a fresh root
            // filesystem. Its volume survives container death, not necessarily a VM restart.
            restart_policy: Some("Always".to_owned()),
            automount_service_account_token: Some(false),
            active_deadline_seconds: Some(req.ttl_seconds.max(1)),
            service_account_name: Some("".to_owned()),
            enable_service_links: Some(false),
            image_pull_secrets: pull_secrets(cfg),
            security_context: Some(pod_security_context()),
            resources: Some(resources(req.resources)),
            init_containers: Some(init),
            containers,
            volumes: Some(volumes),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

/// Every reset root must start empty, even when the image ships files
/// that the unprivileged slot user cannot remove from a sticky directory.
pub(crate) const SLOT_VOLUMES: [(&str, &str); 3] = [
    ("work", daimyo_exec::VOLUME_DIR),
    ("tmp", "/tmp"),
    ("var-tmp", "/var/tmp"),
];

fn slot_volumes(slot: u32) -> impl Iterator<Item = (String, &'static str)> {
    SLOT_VOLUMES
        .into_iter()
        .map(move |(name, path)| (format!("{name}-{slot}"), path))
}

/// The volume of shared cache `name`.
fn cache_volume(name: &str) -> String {
    format!("cache-{name}")
}

/// `HOME` of every member container: inside its own work volume, so a
/// member's release wipes it.
pub const SLOT_HOME: &str = "/workspace/home";
/// Env var carrying the container's zero-based slot index in the swarm pod.
pub const SLOT_INDEX_ENV: &str = "DAIMYO_SLOT_INDEX";
/// Env var carrying the slot's loopback port offset (`slot * SLOT_PORT_STRIDE`).
pub const PORT_OFFSET_ENV: &str = "DAIMYO_PORT_OFFSET";
/// Env var carrying the slot's non-colliding loopback base port
/// (`SLOT_PORT_BASE + slot * SLOT_PORT_STRIDE`).
pub const SLOT_PORT_BASE_ENV: &str = "DAIMYO_SLOT_PORT_BASE";
/// Starting base port for slot 0 (above common dev ports, below Linux ephemeral ports).
pub const SLOT_PORT_BASE: u32 = 20_000;
/// Port spacing reserved for each member slot in a swarm pod's shared loopback namespace.
pub const SLOT_PORT_STRIDE: u32 = 100;

/// Standard environment variables suppressing local browser binary downloads
/// when a sandbox or swarm member holds a remote browser grant. Individual
/// entries may be overridden by `SandboxClassSpec.env`.
pub const REMOTE_BROWSER_ENV: [(&str, &str); 3] = [
    ("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1"),
    ("PUPPETEER_SKIP_DOWNLOAD", "true"),
    ("CYPRESS_INSTALL_BINARY", "0"),
];

/// Grant name conventionally used for a dedicated Deskplane browser MCP grant.
const DESKPLANE_BROWSER_MCP_GRANT: &str = "deskplane-browser";

/// Reports whether `grants` declares remote browser access using existing
/// grant primitives: an outbound `tunnel` grant (`deskplane-tunnel.v1`), a
/// non-denied `deskplane-browser` MCP grant, or an MCP allowlist entry that
/// explicitly permits `open_browser_sandbox` or `browser_*`.
///
/// Generic wildcard allowlists (`"*"` or omitted `tools`) on unrelated MCP
/// grants intentionally do not match.
pub fn has_remote_browser_grant(grants: &[GrantSpec]) -> bool {
    grants.iter().any(|grant| {
        if grant.tunnel.is_some() {
            return true;
        }
        let Some(mcp) = &grant.mcp else {
            return false;
        };
        if grant.name == DESKPLANE_BROWSER_MCP_GRANT {
            return mcp.tools.as_ref().is_none_or(|tools| {
                tools
                    .iter()
                    .any(|tool| tool.entry().policy != ToolPolicy::Deny)
            });
        }
        mcp.tools.as_ref().is_some_and(|tools| {
            tools.iter().any(|tool| {
                let entry = tool.entry();
                entry.policy != ToolPolicy::Deny
                    && (entry.name == "open_browser_sandbox" || entry.name.starts_with("browser_"))
            })
        })
    })
}

fn push_remote_browser_defaults(env: &mut Vec<EnvVar>, class_env: &BTreeMap<String, String>) {
    for (name, value) in REMOTE_BROWSER_ENV {
        if !class_env.contains_key(name) {
            env.push(EnvVar {
                name: name.to_owned(),
                value: Some(value.to_owned()),
                ..EnvVar::default()
            });
        }
    }
}

fn is_slot_managed_env(name: &str) -> bool {
    matches!(
        name,
        "HOME" | SLOT_INDEX_ENV | PORT_OFFSET_ENV | SLOT_PORT_BASE_ENV
    )
}

fn slot_spec(
    req: &PodRequest<'_>,
    cfg: &SandboxConfig,
    layout: SwarmPodLayout<'_>,
    slot: u32,
    has_nix: bool,
) -> Container {
    let mut env: Vec<EnvVar> = req
        .env
        .iter()
        .filter(|(name, _)| !(has_nix && nix::is_managed_env(name)) && !is_slot_managed_env(name))
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: Some(value.clone()),
            ..EnvVar::default()
        })
        .collect();
    if req.remote_browser {
        push_remote_browser_defaults(&mut env, req.env);
    }
    let port_offset = slot.saturating_mul(SLOT_PORT_STRIDE);
    let port_base = SLOT_PORT_BASE.saturating_add(port_offset);
    for (name, value) in [
        ("HOME", SLOT_HOME.to_owned()),
        (SLOT_INDEX_ENV, slot.to_string()),
        (PORT_OFFSET_ENV, port_offset.to_string()),
        (SLOT_PORT_BASE_ENV, port_base.to_string()),
    ] {
        env.push(EnvVar {
            name: name.to_owned(),
            value: Some(value),
            ..EnvVar::default()
        });
    }
    let mut mounts: Vec<_> = slot_volumes(slot)
        .map(|(name, path)| VolumeMount {
            name,
            mount_path: path.to_owned(),
            ..VolumeMount::default()
        })
        .collect();
    mounts.push(VolumeMount {
        name: EXEC_BIN_VOLUME.to_owned(),
        mount_path: EXEC_BIN_DIR.to_owned(),
        read_only: Some(true),
        ..VolumeMount::default()
    });
    for cache in &layout.shared.caches {
        mounts.push(VolumeMount {
            name: cache_volume(&cache.name),
            mount_path: cache.path.clone(),
            ..VolumeMount::default()
        });
    }
    if has_nix {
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
        name: slot_container(slot),
        image: Some(req.image.to_owned()),
        image_pull_policy: Some(cfg.image_pull_policy.clone()),
        command: Some(vec![EXEC_BIN.to_owned(), "init".to_owned()]),
        env: Some(env),
        security_context: Some(restricted_security_context()),
        volume_mounts: Some(mounts),
        resources: None,
        ..Container::default()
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
    if req.remote_browser {
        push_remote_browser_defaults(&mut env, req.env);
    }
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
