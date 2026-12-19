//! The static Nix runtime shared by Kata task/session pods (daimyo-launcher)
//! and sandbox pods (daimyo-sandbox).
//!
//! An `install-nix` init container (image `deploy/images/nix`) copies a static
//! `nix` binary and CA bundle into a shared emptyDir at [`NIX_OPT_MOUNT`] and
//! initializes a writable single-user store at [`NIX_STORE_MOUNT`] under the
//! pod's own uid, strictly outside `/workspace`. The main container mounts the
//! binary read-only, the store read-write and `nix.conf` at
//! [`NIX_CONFIG_MOUNT`]; how `nix.conf` reaches that mount is the caller's.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, ResourceRequirements, SecurityContext, Volume,
    VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;

/// Default Kubernetes `sizeLimit` for a pod's writable `/nix` emptyDir.
pub const DEFAULT_NIX_STORE_SIZE_LIMIT: &str = "10Gi";

/// Name of the init container that copies the static `nix` binary and
/// initializes `/nix`.
pub const INSTALL_NIX_CONTAINER: &str = "install-nix";
/// Command run inside [`INSTALL_NIX_CONTAINER`].
pub const INSTALL_NIX_BIN: &str = "/install-nix";
/// Shared emptyDir holding the static `nix` binary and CA bundle.
pub const NIX_BIN_VOLUME: &str = "nix-bin";
/// Mount point of [`NIX_BIN_VOLUME`] in both `install-nix` (RW) and the main
/// container (RO).
pub const NIX_OPT_MOUNT: &str = "/opt/daimyo/nix";
/// Directory put on `PATH` inside the main container.
pub const NIX_BIN_PATH: &str = "/opt/daimyo/nix/bin";
/// CA bundle copied by `install-nix` for the static `nix` binary's TLS stack.
pub const NIX_SSL_CERT_FILE: &str = "/opt/daimyo/nix/etc/ssl/certs/ca-certificates.crt";
/// Size cap of [`NIX_BIN_VOLUME`]: static `nix` (~40 MiB) + symlinks + CA bundle.
pub const NIX_BIN_SIZE: &str = "128Mi";
/// Writable emptyDir mounted at `/nix` outside `/workspace`.
pub const NIX_STORE_VOLUME: &str = "nix-store";
/// Mount point of [`NIX_STORE_VOLUME`].
pub const NIX_STORE_MOUNT: &str = "/nix";
/// Volume carrying `nix.conf`, mounted read-only at [`NIX_CONFIG_MOUNT`].
pub const NIX_CONFIG_VOLUME: &str = "nix-config";
/// Directory holding `nix.conf`; `NIX_CONF_DIR` points here.
pub const NIX_CONFIG_MOUNT: &str = "/etc/nix";
/// File name (and ConfigMap key) of `nix.conf`.
pub const NIX_CONFIG_KEY: &str = "nix.conf";

/// Always-on static Nix runtime configuration.
///
/// When present, a pod gets an `install-nix` initContainer, a read-only
/// `/opt/daimyo/nix` binary mount, a writable `/nix` store emptyDir outside
/// `/workspace`, `/etc/nix/nix.conf`, and `NIX_CONF_DIR=/etc/nix` +
/// `/opt/daimyo/nix/bin` on `PATH`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NixConfig {
    /// OCI image carrying the static `nix` binary, symlinks, CA certs, and
    /// `/install-nix` helper script.
    pub image: String,
    /// Binary cache URLs written to `substituters` in `/etc/nix/nix.conf`.
    pub substituters: Vec<String>,
    /// Public keys written to `trusted-public-keys` in `/etc/nix/nix.conf`.
    pub trusted_public_keys: Vec<String>,
    /// Kubernetes quantity (`sizeLimit`) for the pod's `/nix` emptyDir
    /// (defaults to [`DEFAULT_NIX_STORE_SIZE_LIMIT`], `"10Gi"`).
    pub store_size_limit: String,
}

impl NixConfig {
    /// A Nix config for `image` with the default `"10Gi"` store limit and no
    /// custom substituters.
    pub fn new(image: impl Into<String>) -> Self {
        Self {
            image: image.into(),
            substituters: Vec::new(),
            trusted_public_keys: Vec::new(),
            store_size_limit: DEFAULT_NIX_STORE_SIZE_LIMIT.to_owned(),
        }
    }
}

/// Renders single-user `/etc/nix/nix.conf` for ephemeral Kata pods.
pub fn render_nix_conf(nix: &NixConfig) -> String {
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

/// `existing` with [`NIX_BIN_PATH`] guaranteed present, or `default` followed
/// by [`NIX_BIN_PATH`] when `existing` is absent or blank. `None` when both
/// are absent: the container then keeps its image's own `PATH`.
pub fn path_with_nix(existing: Option<&str>, default: Option<&str>) -> Option<String> {
    match existing.map(str::trim).filter(|value| !value.is_empty()) {
        Some(path) if path.split(':').any(|segment| segment == NIX_BIN_PATH) => {
            Some(path.to_owned())
        }
        Some(path) => Some(format!("{path}:{NIX_BIN_PATH}")),
        None => default.map(|default| format!("{default}:{NIX_BIN_PATH}")),
    }
}

/// Whether `key` is an environment variable [`runtime_env`] owns, so a
/// caller's own value is dropped in favour of the Nix one.
pub fn is_managed_env(key: &str) -> bool {
    matches!(key, "NIX_CONF_DIR" | "NIX_REMOTE" | "PATH")
}

/// The Nix environment of the main container: `NIX_CONF_DIR`, `NIX_REMOTE`,
/// `NIX_SSL_CERT_FILE` (unless `user_env` sets its own) and, per
/// [`path_with_nix`], `PATH`.
pub fn runtime_env(user_env: &BTreeMap<String, String>, default_path: Option<&str>) -> Vec<EnvVar> {
    let literal = |name: &str, value: String| EnvVar {
        name: name.to_owned(),
        value: Some(value),
        value_from: None,
    };
    let mut env = vec![
        literal("NIX_CONF_DIR", NIX_CONFIG_MOUNT.to_owned()),
        literal("NIX_REMOTE", "local".to_owned()),
    ];
    if !user_env.contains_key("NIX_SSL_CERT_FILE") {
        env.push(literal("NIX_SSL_CERT_FILE", NIX_SSL_CERT_FILE.to_owned()));
    }
    if let Some(path) = path_with_nix(user_env.get("PATH").map(String::as_str), default_path) {
        env.push(literal("PATH", path));
    }
    env
}

/// The `install-nix` init container: copies the static `nix` binary + CA
/// bundle into [`NIX_OPT_MOUNT`] and initializes the writable single-user
/// [`NIX_STORE_MOUNT`] under the pod's uid before the main container starts.
pub fn install_container(
    nix: &NixConfig,
    image_pull_policy: &str,
    security_context: SecurityContext,
    resources: ResourceRequirements,
) -> Container {
    Container {
        name: INSTALL_NIX_CONTAINER.to_owned(),
        image: Some(nix.image.clone()),
        image_pull_policy: Some(image_pull_policy.to_owned()),
        command: Some(vec![INSTALL_NIX_BIN.to_owned()]),
        security_context: Some(security_context),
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
        resources: Some(resources),
        ..Container::default()
    }
}

/// The main container's Nix mounts: the binary read-only, the store
/// read-write and `nix.conf` read-only.
pub fn runtime_mounts() -> Vec<VolumeMount> {
    vec![
        VolumeMount {
            name: NIX_BIN_VOLUME.to_owned(),
            mount_path: NIX_OPT_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        },
        VolumeMount {
            name: NIX_STORE_VOLUME.to_owned(),
            mount_path: NIX_STORE_MOUNT.to_owned(),
            read_only: Some(false),
            ..VolumeMount::default()
        },
        VolumeMount {
            name: NIX_CONFIG_VOLUME.to_owned(),
            mount_path: NIX_CONFIG_MOUNT.to_owned(),
            read_only: Some(true),
            ..VolumeMount::default()
        },
    ]
}

/// EmptyDir holding the static `nix` binary and CA bundle copied by `install-nix`.
pub fn bin_volume() -> Volume {
    Volume {
        name: NIX_BIN_VOLUME.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            size_limit: Some(Quantity(NIX_BIN_SIZE.to_owned())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// Writable emptyDir mounted at `/nix`, outside `/workspace` so a session
/// journal never captures the Nix store.
pub fn store_volume(nix: &NixConfig) -> Volume {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_with_nix_appends_once_and_falls_back_to_the_default() {
        assert_eq!(
            path_with_nix(Some("/usr/bin"), None).as_deref(),
            Some("/usr/bin:/opt/daimyo/nix/bin")
        );
        assert_eq!(
            path_with_nix(Some("/opt/daimyo/nix/bin:/usr/bin"), None).as_deref(),
            Some("/opt/daimyo/nix/bin:/usr/bin")
        );
        assert_eq!(
            path_with_nix(Some("  "), Some("/bin")).as_deref(),
            Some("/bin:/opt/daimyo/nix/bin")
        );
        assert_eq!(path_with_nix(None, None), None);
    }

    #[test]
    fn runtime_env_keeps_a_caller_cert_bundle() {
        let user = BTreeMap::from([("NIX_SSL_CERT_FILE".to_owned(), "/etc/ca.pem".to_owned())]);
        let env = runtime_env(&user, None);
        let names: Vec<&str> = env.iter().map(|var| var.name.as_str()).collect();
        assert_eq!(names, ["NIX_CONF_DIR", "NIX_REMOTE"]);
    }
}
