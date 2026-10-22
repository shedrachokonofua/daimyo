//! How the kit starts an agent: Docker, Kubernetes, or an existing URL.
//!
//! A runtime brings up the kit's [`FakeServices`][crate::fake::FakeServices]
//! via [`AgentRuntime::prepare`] (or runs its own in-pod sidecar), then starts
//! the agent image with the §13.3 environment the kit built. [`UrlRuntime`]
//! skips both steps for an agent that is already running.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;

use daimyo_types::contract::ports;
use serde_json::Value;
use tokio::process::Command;
use url::Url;

use crate::canary::Canary;
use crate::error::{Error, Result};
use crate::fake::FakeServices;

/// Where a started agent finds the fake sidecar (§13.3 URLs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SidecarEndpoints {
    /// Hostname the agent dials.
    pub host: String,
    /// The model endpoint's port (15001 by contract).
    pub model_port: u16,
    /// The Daimyo API's port (15003 by contract).
    pub api_port: u16,
}

/// One mounted file: the config bundle at `/run/config/bundle.json`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Mount {
    /// Host path of the file, or the file's bytes for runtimes that cannot
    /// bind-mount (see [`KubernetesRuntime`][crate::kube::KubernetesRuntime]).
    pub host_path: String,
    /// Absolute path inside the agent container.
    pub container_path: String,
    /// Whether the mount is read-only.
    pub read_only: bool,
}

/// What `exec` inside the agent returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecOutput {
    /// Standard output.
    pub stdout: String,
    /// Standard error.
    pub stderr: String,
    /// Process exit code (-1 when the spawn itself failed to report one).
    pub exit_code: i32,
}

/// Something the kit started and can exec in and stop.
#[async_trait::async_trait]
pub trait AgentInstance: Send + Sync {
    /// Runs `cmd` inside the agent (like `docker exec`) and waits for it.
    async fn exec(&self, cmd: &[&str]) -> Result<ExecOutput>;

    /// Tears the agent down; idempotent.
    async fn stop(&self) -> Result<()>;
}

/// Starts an agent image for one conformance run.
#[async_trait::async_trait]
pub trait AgentRuntime: Send + Sync {
    /// Brings up the fake sidecar, which answers the agent's child calls with
    /// `calls` (keyed `<agent>.<operation>`), and reports the §13.3 endpoints a
    /// started agent will use. Runs before [`AgentRuntime::start`].
    async fn prepare(
        &self,
        canary: Canary,
        calls: BTreeMap<String, Value>,
    ) -> Result<SidecarEndpoints>;

    /// Whether the kit can exec inside the started agent; false means the
    /// secret checks are reported as skipped ([`UrlRuntime`]).
    fn supports_exec(&self) -> bool;

    /// Starts `image` with the §13.3 `env` and `mounts`, and reports the
    /// agent's A2A base URL (no trailing slash).
    async fn start(
        &self,
        image: &str,
        env: BTreeMap<String, String>,
        mounts: Vec<Mount>,
    ) -> Result<RunningAgent>;
}

/// A running agent: its base URL plus exec and stop.
pub struct RunningAgent {
    base_url: Url,
    instance: Arc<dyn AgentInstance>,
}

impl RunningAgent {
    /// Wraps `instance`, served at `base_url`.
    pub fn new(base_url: Url, instance: Arc<dyn AgentInstance>) -> Self {
        Self { base_url, instance }
    }

    /// The agent's A2A base URL.
    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    /// Runs `cmd` inside the agent and waits for it.
    pub async fn exec(&self, cmd: &[&str]) -> Result<ExecOutput> {
        self.instance.exec(cmd).await
    }

    /// Tears the agent down; idempotent.
    pub async fn stop(&self) -> Result<()> {
        self.instance.stop().await
    }
}

/// An agent that is already running: only the HTTP checks apply, and `stop`
/// is a no-op. Used with `daimyo_a2a::testing::EchoAgent` in tests.
pub struct UrlRuntime {
    base: Url,
}

impl UrlRuntime {
    /// Checks the agent served at `base`.
    pub fn new(base: Url) -> Self {
        Self { base }
    }
}

#[async_trait::async_trait]
impl AgentRuntime for UrlRuntime {
    /// Reports the contract ports without binding anything: the kit discards
    /// the environment because it starts no container. The agent calls its own
    /// services, so `calls` never reaches it.
    async fn prepare(
        &self,
        _canary: Canary,
        _calls: BTreeMap<String, Value>,
    ) -> Result<SidecarEndpoints> {
        Ok(SidecarEndpoints {
            host: "127.0.0.1".to_owned(),
            model_port: ports::MODEL,
            api_port: ports::API,
        })
    }

    /// UrlRuntime cannot exec, so the secret checks are skipped.
    fn supports_exec(&self) -> bool {
        false
    }

    /// Wraps the existing agent; `image`, `env` and `mounts` are ignored.
    async fn start(
        &self,
        _image: &str,
        _env: BTreeMap<String, String>,
        _mounts: Vec<Mount>,
    ) -> Result<RunningAgent> {
        Ok(RunningAgent::new(self.base.clone(), Arc::new(UrlInstance)))
    }
}

/// The [`UrlRuntime`] instance: exec is unsupported, stop is a no-op.
struct UrlInstance;

#[async_trait::async_trait]
impl AgentInstance for UrlInstance {
    async fn exec(&self, _cmd: &[&str]) -> Result<ExecOutput> {
        Err(Error::ExecUnsupported(
            "UrlRuntime checks an already-running agent and cannot exec".to_owned(),
        ))
    }

    async fn stop(&self) -> Result<()> {
        Ok(())
    }
}

/// Starts the agent image with the local Docker daemon or a `docker`-compatible
/// CLI such as rootful Podman.
pub struct DockerRuntime {
    program: String,
    fakes: std::sync::Mutex<Option<Arc<FakeServices>>>,
}

impl DockerRuntime {
    /// Runs the agent image with `docker` from `PATH`.
    pub fn new() -> Self {
        Self {
            program: "docker".to_owned(),
            fakes: std::sync::Mutex::new(None),
        }
    }

    /// Runs the agent image with another `docker`-compatible CLI.
    pub fn with_program(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            fakes: std::sync::Mutex::new(None),
        }
    }
}

impl Default for DockerRuntime {
    /// `docker` from `PATH`.
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl AgentRuntime for DockerRuntime {
    /// Starts the in-process fake services bound to the host's outbound
    /// address and reports that address: a container reaches it across the
    /// runtime's bridge because the address is host-local. Binding that one
    /// address leaves every other host address unbound, but it sits on a
    /// real network: anything on it can reach the unauthenticated fakes
    /// until the run ends, so this runtime belongs on CI or disposable
    /// hosts, not shared machines.
    async fn prepare(
        &self,
        canary: Canary,
        calls: BTreeMap<String, Value>,
    ) -> Result<SidecarEndpoints> {
        let host = container_host()?;
        let fakes =
            FakeServices::start_on_host(&host, ports::MODEL, ports::API, canary, calls).await?;
        let endpoints = SidecarEndpoints {
            host,
            model_port: fakes.model_port(),
            api_port: fakes.api_port(),
        };
        *self.fakes.lock().expect("docker locks are clean") = Some(Arc::new(fakes));
        Ok(endpoints)
    }

    /// Docker can exec, so the secret checks run.
    fn supports_exec(&self) -> bool {
        true
    }

    /// Runs `docker run -d` with the environment and mounts, and resolves the
    /// agent's base URL from the published port.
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
        let args = docker_run_args(&name, image, &env, &mounts);
        let output = Command::new(&self.program)
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| {
                Error::Docker(format!("{program} run: {error}", program = self.program))
            })?;
        if !output.status.success() {
            return Err(Error::Docker(format!(
                "docker run failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
                    .chars()
                    .take(300)
                    .collect::<String>()
            )));
        }
        let id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        let fakes = self
            .fakes
            .lock()
            .expect("docker locks are clean")
            .clone()
            .ok_or_else(|| {
                Error::Runtime("DockerRuntime::prepare was not called first".to_owned())
            })?;
        let base_url = published_port(&self.program, &id).await?;
        Ok(RunningAgent::new(
            base_url,
            Arc::new(DockerInstance {
                program: self.program.clone(),
                name,
                fakes,
            }),
        ))
    }
}

/// The host address a container reaches: the outbound interface's address,
/// which a connected UDP socket selects without sending a packet. Docker
/// (Linux or Desktop) and rootful Podman deliver container traffic to that
/// host-local address across their bridge. Rootless Podman's pasta default
/// instead copies the host's addresses into the container, so the address
/// would loop back to the container itself: that runtime is unsupported.
fn container_host() -> Result<String> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").map_err(|error| {
        Error::Runtime(format!(
            "cannot determine the container host address: {error}"
        ))
    })?;
    socket.connect("192.0.2.1:9").map_err(|error| {
        Error::Runtime(format!(
            "cannot determine the container host address: {error}"
        ))
    })?;
    let ip = socket
        .local_addr()
        .map_err(|error| {
            Error::Runtime(format!(
                "cannot determine the container host address: {error}"
            ))
        })?
        .ip();
    if ip.is_loopback() || ip.is_unspecified() {
        return Err(Error::Runtime(format!(
            "the host address {ip} is not reachable from a container"
        )));
    }
    Ok(ip.to_string())
}

/// The `docker run -d` arguments for one agent: detached, removed on stop,
/// loopback-published 8080, the §13.3 environment, and the bind mounts.
fn docker_run_args(
    name: &str,
    image: &str,
    env: &BTreeMap<String, String>,
    mounts: &[Mount],
) -> Vec<String> {
    let mut args = vec![
        "run".to_owned(),
        "-d".to_owned(),
        "--rm".to_owned(),
        "--name".to_owned(),
        name.to_owned(),
        "-p".to_owned(),
        "127.0.0.1::8080/tcp".to_owned(),
    ];
    for (key, value) in env {
        args.push("-e".to_owned());
        args.push(format!("{key}={value}"));
    }
    for mount in mounts {
        let mut spec = format!(
            "type=bind,source={},target={}",
            mount.host_path, mount.container_path
        );
        if mount.read_only {
            spec.push_str(",readonly");
        }
        args.push("--mount".to_owned());
        args.push(spec);
    }
    args.push(image.to_owned());
    args
}

/// Resolves the agent's base URL from its loopback-published port.
async fn published_port(program: &str, id: &str) -> Result<Url> {
    let output = Command::new(program)
        .args(["port", id, "8080/tcp"])
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|error| Error::Docker(format!("{program} port: {error}")))?;
    if !output.status.success() {
        return Err(Error::Docker(format!(
            "docker port failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(300)
                .collect::<String>()
        )));
    }
    let mapping = String::from_utf8_lossy(&output.stdout);
    let (host, port) = parse_port_mapping(mapping.trim())
        .ok_or_else(|| Error::Docker(format!("cannot parse `docker port`: {mapping:?}")))?;
    format!("http://{host}:{port}")
        .parse()
        .map_err(|error| Error::Docker(format!("invalid published port: {error}")))
}

/// Parses `docker port` output like `127.0.0.1:49153` or `[::1]:49153`.
fn parse_port_mapping(mapping: &str) -> Option<(String, u16)> {
    let (host, port) = mapping.trim().rsplit_once(':')?;
    let port = port.trim().parse().ok()?;
    Some((host.trim_matches(['[', ']']).to_owned(), port))
}

/// The [`DockerRuntime`] instance: `docker exec` and `docker rm -f`.
struct DockerInstance {
    program: String,
    name: String,
    #[allow(dead_code)]
    fakes: Arc<FakeServices>,
}

#[async_trait::async_trait]
impl AgentInstance for DockerInstance {
    async fn exec(&self, cmd: &[&str]) -> Result<ExecOutput> {
        let output = Command::new(&self.program)
            .arg("exec")
            .arg(&self.name)
            .args(cmd)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| Error::Docker(format!("{} exec: {error}", self.program)))?;
        Ok(ExecOutput {
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            exit_code: output.status.code().unwrap_or(-1),
        })
    }

    async fn stop(&self) -> Result<()> {
        let output = Command::new(&self.program)
            .args(["rm", "-f", &self.name])
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| Error::Docker(format!("{} rm: {error}", self.program)))?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("No such container") {
            return Ok(());
        }
        Err(Error::Docker(format!(
            "docker rm failed ({}): {}",
            output.status,
            stderr.chars().take(300).collect::<String>()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docker_args_carry_env_mounts_and_loopback_publish() {
        let args = docker_run_args(
            "daimyo-conformance-x",
            "registry.example/echo@sha256:abc",
            &BTreeMap::from([
                ("DAIMYO_TASK_ID".to_owned(), "01J9Z8".to_owned()),
                (
                    "DAIMYO_MODEL_BASE_URL".to_owned(),
                    "http://192.0.2.10:15001/v1".to_owned(),
                ),
            ]),
            &[Mount {
                host_path: "/tmp/bundle.json".to_owned(),
                container_path: "/run/config/bundle.json".to_owned(),
                read_only: true,
            }],
        );
        assert_eq!(
            args,
            vec![
                "run",
                "-d",
                "--rm",
                "--name",
                "daimyo-conformance-x",
                "-p",
                "127.0.0.1::8080/tcp",
                "-e",
                "DAIMYO_MODEL_BASE_URL=http://192.0.2.10:15001/v1",
                "-e",
                "DAIMYO_TASK_ID=01J9Z8",
                "--mount",
                "type=bind,source=/tmp/bundle.json,target=/run/config/bundle.json,readonly",
                "registry.example/echo@sha256:abc",
            ],
        );
    }

    #[test]
    fn docker_port_mappings_parse() {
        assert_eq!(
            parse_port_mapping("127.0.0.1:49153"),
            Some(("127.0.0.1".to_owned(), 49153))
        );
        assert_eq!(
            parse_port_mapping("[::1]:49153"),
            Some(("::1".to_owned(), 49153))
        );
        assert_eq!(parse_port_mapping("garbage"), None);
    }

    #[test]
    fn the_advertised_host_is_a_bindable_routable_ip() {
        // The seam binds exactly the address it advertises, and that address
        // must be reachable from a container: an IP on a real interface, not
        // loopback (unreachable across a bridge) or an alias name (binds
        // nothing). The probe needs a default route, which any host able to
        // run the docker runtime also has.
        let host = container_host().expect("a default route selects an address");
        let ip: std::net::IpAddr = host.parse().expect("the host address is an IP");
        assert!(!ip.is_loopback());
        assert!(!ip.is_unspecified());
    }
}
