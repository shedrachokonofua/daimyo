//! The Kubernetes backend: one Kata pod per task (§8.3).

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use daimyo_types::grants::{GrantsFile, SecretBinding};
use k8s_openapi::api::core::v1::{
    ConfigMap, ContainerStateTerminated, PersistentVolumeClaim, Pod, Secret,
};
use kube::api::{
    Api, ApiResource, DeleteParams, DynamicObject, GroupVersionKind, ListParams, Patch,
    PatchParams, PostParams, Preconditions,
};
use kube::{Client, Resource, ResourceExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use url::Url;

use crate::backend::{Backend, FoundObject, Handle, TaskObject, TaskObjectKind};
use crate::error::LaunchError;
use crate::manifest::{
    self, AGENT_CONTAINER, BOOTSTRAP_CONTAINER, RESULT_READER_CONTAINER, SIDECAR_CONTAINER,
};
use crate::spec::{KataConfig, LaunchSpec, WorkspaceVolume, agent_url};

/// How long `start` waits for the sidecar and the agent to answer `/readyz`.
pub const START_TIMEOUT: Duration = Duration::from_secs(300);
/// How often the pod is read and `/readyz` probed while waiting for
/// readiness: a task is `running` at most this long after it is ready.
const POLL_INTERVAL: Duration = Duration::from_millis(150);
/// How long `snapshot_workspace_pvc(..., wait_ready = true)` waits for CSI
/// `status.readyToUse == true`.
const SNAPSHOT_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// The termination grace Kubernetes gives a pod whose spec sets none.
const DEFAULT_TERMINATION_GRACE: Duration = Duration::from_secs(30);
/// How long past a deleted pod's grace period `finish` keeps waiting for the
/// apiserver to drop it before force-deleting the object.
const TERMINATION_MARGIN: Duration = Duration::from_secs(15);
/// How long `replace_grants` waits for the sidecar to install a renewed
/// grants file. The command only validates and writes a small file; a longer
/// wait means the exec stream is wedged, and the engine retries the renewal.
const INSTALL_GRANTS_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `read_grants` waits for the sidecar to print its effective
/// grants file.
const READ_GRANTS_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `wait_command` waits for `daimyo-sidecar read-result` to return.
const READ_RESULT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum attempts for `daimyo-sidecar read-result` on transient K8s API /
/// exec errors after the command container has already exited (R2 §2.4).
const MAX_READ_RESULT_ATTEMPTS: usize = 5;
/// Short bounded timeout for probing `daimyo-sidecar capabilities` so a
/// pre-deploy sidecar (whose unknown subcommand falls through to `serve` and
/// may hang if S3 is unreachable) never wedges cancel/close/revoke (R3 New 2).
const CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum consecutive transient Kubernetes API errors tolerated by
/// `wait_command` before failing the command task (1.8).
const MAX_WAIT_COMMAND_TRANSIENT_ERRORS: usize = 10;

/// Launches each task as a Kata pod with a native sidecar (§8.3, §22).
///
/// The agent container never mounts the grants Secret and never receives an
/// environment value from a Secret; credentials stay inside `daimyo-sidecar`.
pub struct KataPodBackend {
    client: Client,
    http: reqwest::Client,
    cfg: KataConfig,
    /// How long [`Backend::start`] waits for readiness. Tests shorten it.
    start_timeout: Duration,
    /// The `(namespace, kind)` listings already reported forbidden, so the
    /// reaper logs a missing `list` permission once per process, not per sweep.
    forbidden: std::sync::Mutex<std::collections::BTreeSet<(String, TaskObjectKind)>>,
    /// Told how long each stage of a successful start took (§15.4).
    observer: Option<std::sync::Arc<dyn LaunchObserver>>,
}

/// Receives the stages of each start that reached readiness (§15.4).
///
/// The engine's metrics implement it; the launcher itself keeps no registry.
pub trait LaunchObserver: Send + Sync {
    /// One stage of one successful start: `stage` is one of
    /// [`LAUNCH_STAGES`], and `elapsed` is the time spent in that stage alone.
    fn launch_stage(&self, launch: LaunchLabels<'_>, stage: &'static str, elapsed: Duration);
}

/// What a start is, as the stage histogram labels it (§15.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaunchLabels<'a> {
    /// Organization that owns the workload.
    pub org: &'a str,
    /// Agent the workload executes.
    pub agent: &'a str,
    /// One of [`LAUNCH_WORKLOADS`].
    pub workload: &'static str,
}

/// The `workload` label of a start (§15.4):
/// - `task`: a one-shot task's pod;
/// - `session`: a session pod with nothing to restore (a new session, or a
///   relaunch of one that never saved a workspace);
/// - `resume`: a session pod that restores a saved workspace or a journal
///   before the agent starts.
pub const LAUNCH_WORKLOADS: [&str; 3] = ["task", "session", "resume"];

impl<'a> LaunchLabels<'a> {
    /// The labels of the start `spec` describes.
    pub fn of(spec: &'a LaunchSpec) -> Self {
        let workload = match spec.target.workload {
            daimyo_types::workload::Workload::Task(_) => "task",
            daimyo_types::workload::Workload::Session(_)
                if spec.restore.is_some() || spec.journal_restore.is_some() =>
            {
                "resume"
            }
            daimyo_types::workload::Workload::Session(_) => "session",
        };
        Self {
            org: spec.target.org.as_str(),
            agent: spec.target.agent.as_str(),
            workload,
        }
    }
}

/// The stages of a Kata start, in order (§15.4):
/// - `create`: the Secret, ConfigMap and pod are written to the API server;
/// - `schedule`: the pod waits for a node;
/// - `sandbox`: the node boots the VM and gives the pod its network;
/// - `init`: the init containers run (restore, input and memory fetch) and
///   the sidecar starts;
/// - `containers`: the agent container starts and the sidecar reports ready;
/// - `ready`: the agent answers `/readyz`.
pub const LAUNCH_STAGES: [&str; 6] = [
    "create",
    "schedule",
    "sandbox",
    "init",
    "containers",
    "ready",
];

/// When a start first passed each milestone, as the readiness poll saw it.
///
/// The poll reads the pod every [`POLL_INTERVAL`], so each stage is known to
/// that resolution. A milestone seen with an earlier one still missing (two
/// passed between polls) stamps both at once: the earlier stage then takes
/// the whole span and the later one zero.
struct StageClock {
    started: Instant,
    /// `created`, `scheduled`, `sandbox`, `initialized`, `containers`.
    marks: [Option<Instant>; 5],
}

impl StageClock {
    fn new(started: Instant) -> Self {
        Self {
            started,
            marks: [None; 5],
        }
    }

    /// Stamps milestone `index` and every earlier one not yet seen.
    fn mark(&mut self, index: usize, now: Instant) {
        for mark in &mut self.marks[..=index] {
            mark.get_or_insert(now);
        }
    }

    /// Stamps the milestones `pod` has passed.
    fn see(&mut self, pod: &Pod, now: Instant) {
        self.mark(0, now);
        let passed = if containers_started(pod) {
            4
        } else if pod_condition(pod, "Initialized") {
            3
        } else if pod_condition(pod, "PodReadyToStartContainers") || pod_ip(pod).is_some() {
            2
        } else if pod
            .spec
            .as_ref()
            .is_some_and(|spec| spec.node_name.is_some())
        {
            1
        } else {
            return;
        };
        self.mark(passed, now);
    }

    /// Each stage's own duration, given the start answered `/readyz` at `ready`.
    fn stages(mut self, ready: Instant) -> [(&'static str, Duration); 6] {
        self.mark(4, ready);
        let mut previous = self.started;
        let mut stages = [("", Duration::ZERO); 6];
        let ends = self.marks.into_iter().flatten().chain([ready]);
        for ((slot, name), end) in stages.iter_mut().zip(LAUNCH_STAGES).zip(ends) {
            *slot = (name, end.saturating_duration_since(previous));
            previous = end;
        }
        stages
    }
}

/// Whether `pod` reports the condition `kind` as true.
fn pod_condition(pod: &Pod, kind: &str) -> bool {
    pod.status
        .as_ref()
        .and_then(|status| status.conditions.as_deref())
        .unwrap_or_default()
        .iter()
        .any(|condition| condition.type_ == kind && condition.status == "True")
}

impl KataPodBackend {
    /// A backend talking to `client`'s cluster with `cfg`.
    pub fn new(client: Client, cfg: KataConfig) -> Self {
        let start_timeout = Duration::from_secs(cfg.start_timeout_secs.max(1));
        Self {
            client,
            http: reqwest::Client::new(),
            cfg,
            start_timeout,
            forbidden: Default::default(),
            observer: None,
        }
    }

    /// Reports each successful start's stages to `observer` (§15.4).
    pub fn with_observer(mut self, observer: std::sync::Arc<dyn LaunchObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// The runtime class task pods ask for.
    pub fn runtime_class(&self) -> &str {
        &self.cfg.runtime_class
    }

    /// Shortens the readiness wait. Production uses [`START_TIMEOUT`].
    #[cfg(test)]
    pub(crate) fn with_start_timeout(mut self, timeout: Duration) -> Self {
        self.start_timeout = timeout;
        self
    }
}

/// What [`Handle`] carries for this backend: enough to find the pod again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PodHandle {
    namespace: String,
    pod: String,
    secret: String,
    config_map: String,
    agent_port: u16,
    /// When the task must be finished by.
    deadline: DateTime<Utc>,
}

impl PodHandle {
    fn from_handle(handle: &Handle) -> Result<Self, LaunchError> {
        serde_json::from_value(handle.0.clone())
            .map_err(|error| LaunchError::Handle(error.to_string()))
    }
}

#[async_trait]
impl Backend for KataPodBackend {
    async fn prepare_grants(
        &self,
        target: &crate::LaunchTarget,
    ) -> Result<SecretBinding, LaunchError> {
        let namespace = daimyo_types::crd::tasks_namespace(&target.org);
        let secret = Secret {
            metadata: kube::api::ObjectMeta {
                name: Some(manifest::object_name(&target.workload, "-grants")),
                namespace: Some(namespace.clone()),
                labels: Some(std::collections::BTreeMap::from([
                    (manifest::LABEL_ORG.to_owned(), target.org.to_string()),
                    (
                        manifest::LABEL_PROJECT.to_owned(),
                        target.project.to_string(),
                    ),
                    (manifest::LABEL_AGENT.to_owned(), target.agent.to_string()),
                    (manifest::LABEL_TASK.to_owned(), target.workload.to_string()),
                ])),
                ..Default::default()
            },
            type_: Some("Opaque".to_owned()),
            ..Default::default()
        };
        let secret = create(
            &Api::<Secret>::namespaced(self.client.clone(), &namespace),
            &secret,
        )
        .await?;
        secret_binding(&secret)
    }

    async fn grant_binding(&self, handle: &Handle) -> Result<SecretBinding, LaunchError> {
        let handle = PodHandle::from_handle(handle)?;
        let secret = Api::<Secret>::namespaced(self.client.clone(), &handle.namespace)
            .get(&handle.secret)
            .await
            .map_err(LaunchError::Kubernetes)?;
        secret_binding(&secret)
    }

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        if let WorkspaceVolume::Pvc {
            claim_name,
            from_snapshot,
            storage_class,
            size,
        } = &spec.workspace
        {
            self.ensure_workspace_pvc(
                &spec.namespace,
                &spec.target,
                claim_name,
                storage_class,
                size,
                from_snapshot.as_deref(),
            )
            .await?;
        }
        let objects = manifest::task_objects(spec, &self.cfg);
        let handle = PodHandle {
            namespace: spec.namespace.clone(),
            pod: objects.pod.name_any(),
            secret: objects.secret.name_any(),
            config_map: objects.config_map.name_any(),
            agent_port: self.cfg.agent_port,
            deadline: spec.deadline,
        };
        match self.launch(&objects, &handle, LaunchLabels::of(spec)).await {
            Ok(url) => Ok((
                Handle(serde_json::to_value(&handle).expect("handle serializes")),
                url,
            )),
            Err(error) => {
                // Readiness retries reuse tokens bound to the reserved Secret.
                // Every other failed start leaves nothing behind: a session
                // retries under the same names, so a leftover Secret would
                // hand the next pod revoked grants.
                let cleanup = if spec.grants.grants.iter().any(|grant| {
                    matches!(grant, daimyo_types::grants::IssuedGrant::Kubernetes { .. })
                }) {
                    self.remove_workload(&handle).await
                } else {
                    self.discard_unrecorded(&handle.namespace, &spec.target.workload)
                        .await
                };
                if let Err(cleanup) = cleanup {
                    return Err(LaunchError::Handle(format!(
                        "failed start ({error}) could not be cleaned up: {cleanup}"
                    )));
                }
                Err(error)
            }
        }
    }

    async fn start_command(
        &self,
        spec: &LaunchSpec,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<Handle, LaunchError> {
        let objects = manifest::command_task_objects(spec, cmd, &self.cfg);

        let handle = PodHandle {
            namespace: spec.namespace.clone(),
            pod: objects.pod.name_any(),
            secret: objects.secret.name_any(),
            config_map: objects.config_map.name_any(),
            agent_port: self.cfg.agent_port,
            deadline: spec.deadline,
        };
        let secrets = Api::<Secret>::namespaced(self.client.clone(), &handle.namespace);
        match secrets
            .create(&PostParams::default(), &objects.secret)
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.is_already_exists() => {
                let secret = secrets
                    .get(&objects.secret.name_any())
                    .await
                    .map_err(LaunchError::Kubernetes)?;
                if secret.data != objects.secret.data {
                    let patch = serde_json::json!({ "data": objects.secret.data });
                    secrets
                        .patch(
                            &secret.name_any(),
                            &PatchParams::default(),
                            &Patch::Merge(&patch),
                        )
                        .await
                        .map_err(LaunchError::Kubernetes)?;
                }
            }
            Err(error) => return Err(create_error(error)),
        }
        create(
            &Api::<ConfigMap>::namespaced(self.client.clone(), &handle.namespace),
            &objects.config_map,
        )
        .await?;
        create(
            &Api::<Pod>::namespaced(self.client.clone(), &handle.namespace),
            &objects.pod,
        )
        .await?;
        Ok(Handle(
            serde_json::to_value(&handle).expect("handle serializes"),
        ))
    }

    async fn wait_command(
        &self,
        handle: &Handle,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<daimyo_types::command_task::CommandTaskOutcome, LaunchError> {
        let pod_handle: PodHandle = serde_json::from_value(handle.0.clone())
            .map_err(|err| LaunchError::Handle(err.to_string()))?;
        let pods = Api::<Pod>::namespaced(self.client.clone(), &pod_handle.namespace);
        let pod_name = pod_handle.pod.clone();
        let exit_code = wait_for_agent_exit(
            || {
                let pods = pods.clone();
                let pod_name = pod_name.clone();
                async move {
                    match pods.get(&pod_name).await {
                        Ok(pod) => Ok(extract_agent_exit_code(&pod)),
                        Err(kube::Error::Api(status))
                            if status.is_not_found() || status.code == 410 =>
                        {
                            Err(WaitPollError::Vanished(format!(
                                "command pod {pod_name} vanished"
                            )))
                        }
                        Err(error) => Err(WaitPollError::Transient(LaunchError::Kubernetes(error))),
                    }
                }
            },
            Duration::from_millis(500),
            MAX_WAIT_COMMAND_TRANSIENT_ERRORS,
        )
        .await?;

        // Capture the bounded regular result file (<= 64 KiB, no symlinks) from
        // the read-only `result-reader` container before the caller tears down
        // the pod (§8.6, 1.8). Retry transient Kubernetes API / exec errors so
        // one apiserver hiccup after exit 0 never discards the captured result (R2 §2.4).
        let read_args = vec![
            "read-result".to_owned(),
            "--dir".to_owned(),
            "/workspace/output".to_owned(),
            "--path".to_owned(),
            cmd.result_path.clone(),
        ];
        let exec_res = read_result_with_retry(
            || async {
                tokio::time::timeout(
                    READ_RESULT_TIMEOUT,
                    self.exec_in_container(handle, RESULT_READER_CONTAINER, &read_args, None),
                )
                .await
                .map_err(|_| LaunchError::ExecTimeout(READ_RESULT_TIMEOUT))?
            },
            Duration::from_millis(100),
            MAX_READ_RESULT_ATTEMPTS,
        )
        .await?;
        let captured = parse_captured_result(&exec_res.stdout)?;

        let stderr = pods
            .logs(
                &pod_handle.pod,
                &kube::api::LogParams {
                    container: Some(AGENT_CONTAINER.to_owned()),
                    tail_lines: Some(64),
                    limit_bytes: Some(8192),
                    ..Default::default()
                },
            )
            .await
            .ok()
            .filter(|s| !s.is_empty());
        Ok(daimyo_types::command_task::CommandTaskOutcome {
            exit_code,
            class: cmd.class.clone(),
            image: cmd.image.clone(),
            result_path: cmd.result_path.clone(),
            result_digest: captured.digest,
            result_bytes: captured.bytes,
            result: captured.value,
            stderr,
        })
    }

    async fn discard_unrecorded(
        &self,
        namespace: &str,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<(), LaunchError> {
        // Force deletion: placement can race a capacity timeout, and a normal
        // grace period would let the next start reuse a terminating pod.
        delete_with_params(
            &Api::<Pod>::namespaced(self.client.clone(), namespace),
            &manifest::object_name(workload, ""),
            &DeleteParams {
                grace_period_seconds: Some(0),
                ..DeleteParams::default()
            },
        )
        .await?;
        delete(
            &Api::<Secret>::namespaced(self.client.clone(), namespace),
            &manifest::object_name(workload, "-grants"),
        )
        .await?;
        delete(
            &Api::<ConfigMap>::namespaced(self.client.clone(), namespace),
            &manifest::object_name(workload, "-config"),
        )
        .await
    }

    async fn find_unrecorded(
        &self,
        _runtime: crate::spec::Runtime,
        namespace: &str,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<Vec<FoundObject>, LaunchError> {
        let client = &self.client;
        let pods = Api::<Pod>::namespaced(client.clone(), namespace);
        let secrets = Api::<Secret>::namespaced(client.clone(), namespace);
        let config_maps = Api::<ConfigMap>::namespaced(client.clone(), namespace);
        let name = |suffix| manifest::object_name(workload, suffix);
        let found = [
            found(&pods, TaskObjectKind::Pod, name("")).await?,
            found(&secrets, TaskObjectKind::Secret, name("-grants")).await?,
            found(&config_maps, TaskObjectKind::ConfigMap, name("-config")).await?,
        ];
        Ok(found.into_iter().flatten().collect())
    }

    async fn discard_found(
        &self,
        _runtime: crate::spec::Runtime,
        namespace: &str,
        _workload: &daimyo_types::workload::Workload,
        found: &[FoundObject],
    ) -> Result<(), LaunchError> {
        for FoundObject { kind, name, uid } in found {
            let client = self.client.clone();
            match kind {
                // Forced for the reason `discard_unrecorded` forces it.
                TaskObjectKind::Pod => {
                    let pods = Api::<Pod>::namespaced(client, namespace);
                    delete_exactly(&pods, name, uid, Some(0)).await?;
                }
                TaskObjectKind::Secret => {
                    let secrets = Api::<Secret>::namespaced(client, namespace);
                    delete_exactly(&secrets, name, uid, None).await?;
                }
                TaskObjectKind::ConfigMap => {
                    let config_maps = Api::<ConfigMap>::namespaced(client, namespace);
                    delete_exactly(&config_maps, name, uid, None).await?;
                }
                // A workspace outlives the launches that use it.
                TaskObjectKind::PersistentVolumeClaim | TaskObjectKind::VolumeSnapshot => {}
            }
        }
        Ok(())
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        // The Secret goes stale the moment a renewal is installed live, so the
        // file the proxy enforces is read from the sidecar itself.
        let bytes = self.read_effective_grants(handle).await?;
        serde_json::from_slice(&bytes)
            .map_err(|_| LaunchError::Handle("the pod's grants file does not parse".to_owned()))
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        let handle = PodHandle::from_handle(handle)?;
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &handle.namespace);
        match pods
            .get_opt(&handle.pod)
            .await
            .map_err(LaunchError::Kubernetes)?
        {
            // Gone, or gone for good: adoption treats both as `lost`. An agent
            // that exited cannot be reattached, even while the sidecar beside
            // it runs, so its pod is gone too (§8.5).
            None => Ok(None),
            Some(pod) if pod_failed(&pod) || agent_exited(&pod) => Ok(None),
            Some(pod) => Ok(pod_ip(&pod)
                .map(|ip| agent_url(ip, handle.agent_port))
                .transpose()?),
        }
    }

    async fn fetch_inputs(
        &self,
        handle: &Handle,
        files: &serde_json::Value,
    ) -> Result<(), LaunchError> {
        let args = live_inputs_args(files);
        let output = self
            .exec_in_sidecar(handle, &args, Duration::from_secs(315))
            .await
            .map_err(classify_live_inputs_exec_error)?;
        #[derive(Deserialize)]
        struct Response {
            status: u16,
            body: serde_json::Value,
        }
        let response: Response = serde_json::from_slice(&output.stdout)
            .map_err(|_| LaunchError::Inputs("invalid inputs --live response".into()))?;
        parse_live_inputs_response(response.status, response.body, files)
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.remove(&PodHandle::from_handle(handle)?).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        // Dropping the exec closes its stream; the pod's teardown ends a
        // command that keeps running inside it.
        tokio::time::timeout(timeout, self.exec(handle, args, None))
            .await
            .map_err(|_| LaunchError::ExecTimeout(timeout))?
    }

    /// Delivers `grants` to the running sidecar, then records them in the
    /// Secret, as a compare-and-swap on the file the sidecar enforces:
    ///
    /// 1. `read-grants` returns the exact bytes in force; their SHA-256 is
    ///    the expected hash. A failure here changed nothing and is returned
    ///    as is.
    /// 2. `install-grants --expected-sha256 <hash>` gets the candidate on
    ///    stdin and installs it only while the sidecar's file still hashes to
    ///    `<hash>`, under the sidecar's install lock. An install that was
    ///    delayed behind a newer one is refused there, so it can never put an
    ///    older file over a newer one.
    /// 3. Only after that is confirmed is the Secret patched with the same
    ///    candidate bytes, so a relaunch sees them.
    ///
    /// Any failure from step 2 on may have left the candidate installed (the
    /// exec can fail or time out after the sidecar acted), so it is
    /// [`LaunchError::GrantsDeliveryUncertain`]; the live file is never
    /// rolled back.
    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        if grants.has_scoped_git_write() && !self.sidecar_supports_scoped_git(handle).await? {
            return Err(LaunchError::Handle(
                "sidecar does not advertise scoped-git-writes".to_owned(),
            ));
        }
        let pod = PodHandle::from_handle(handle)?;
        // Errors before the install exec started are confirmed undelivered.
        let current = self.read_effective_grants(handle).await?;
        if let Ok(current_grants) = serde_json::from_slice::<GrantsFile>(&current)
            && current_grants.revoked
            && !grants.revoked
        {
            return Err(LaunchError::Handle(
                "refusing to overwrite revoked grants with non-revoked grants".to_owned(),
            ));
        }
        let expected = sha256_hex(&current);
        // The same bytes go to the sidecar and the Secret. They travel over
        // stdin: an exec argv is part of the apiserver request URI and
        // reaches audit logs, and these are live credentials. The compact
        // JSON holds no raw newline, so a trailing `\n` (transport framing
        // only, never part of the installed bytes) ends the input without
        // relying on the exec protocol to signal stdin close.
        let mut data = manifest::grants_data(grants);
        let candidate = data
            .remove(manifest::GRANTS_KEY)
            .expect("grants_data holds the grants file");
        let mut line = candidate.0.clone();
        line.push(b'\n');
        let wants_wait_drain = grants.revoked || grants.grants.is_empty();
        // Pre-deploy (origin/main) sidecars do not recognize `--wait-drain` and
        // reject any 3rd argument on `install-grants`. Only pass `--wait-drain`
        // when the sidecar advertises our capabilities subcommand, and also fall
        // back to the legacy 2-arg call if `install-grants` rejects the flag
        // (review round 2 §1.4).
        let use_wait_drain = if wants_wait_drain {
            match self.sidecar_supports_scoped_git(handle).await {
                Ok(supported) => supported,
                Err(LaunchError::PodVanished(msg)) => return Err(LaunchError::PodVanished(msg)),
                Err(_) => false,
            }
        } else {
            false
        };
        let mut used_legacy_fallback = wants_wait_drain && !use_wait_drain;
        let args = install_grants_args(&expected, use_wait_drain);
        let install_res = tokio::time::timeout(
            INSTALL_GRANTS_TIMEOUT,
            self.exec(handle, &args, Some(&line)),
        )
        .await;
        match install_res {
            Ok(Ok(_)) => {}
            Ok(Err(error)) if use_wait_drain && is_legacy_install_grants_arg_error(&error) => {
                used_legacy_fallback = true;
                let fallback_args = install_grants_args(&expected, false);
                match tokio::time::timeout(
                    INSTALL_GRANTS_TIMEOUT,
                    self.exec(handle, &fallback_args, Some(&line)),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => {
                        return Err(LaunchError::GrantsDeliveryUncertain(Box::new(err)));
                    }
                    Err(_) => {
                        return Err(LaunchError::GrantsDeliveryUncertain(Box::new(
                            LaunchError::ExecTimeout(INSTALL_GRANTS_TIMEOUT),
                        )));
                    }
                }
            }
            Ok(Err(error)) => return Err(LaunchError::GrantsDeliveryUncertain(Box::new(error))),
            Err(_) => {
                return Err(LaunchError::GrantsDeliveryUncertain(Box::new(
                    LaunchError::ExecTimeout(INSTALL_GRANTS_TIMEOUT),
                )));
            }
        }
        let secrets: Api<Secret> = Api::namespaced(self.client.clone(), &pod.namespace);
        let patch = serde_json::json!({ "data": { manifest::GRANTS_KEY: candidate } });
        secrets
            .patch(&pod.secret, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .map_err(|error| {
                LaunchError::GrantsDeliveryUncertain(Box::new(LaunchError::Kubernetes(error)))
            })?;
        if used_legacy_fallback {
            // Revoked file is installed on the legacy sidecar (blocking new
            // requests), but the old binary never waits for in-flight Git pushes;
            // report this explicitly so callers do not claim `drained` yet (R3 New 1).
            return Err(LaunchError::LegacyRevocationNotDrained);
        }
        Ok(())
    }

    async fn sidecar_supports_scoped_git(&self, handle: &Handle) -> Result<bool, LaunchError> {
        self.probe_scoped_git_with_timeout(handle, CAPABILITY_PROBE_TIMEOUT)
            .await
    }

    async fn task_objects(&self, namespace: &str) -> Result<Vec<TaskObject>, LaunchError> {
        // Each kind is listed independently: a kind the role may not list
        // (403) is skipped so the others are still reaped.
        let listings = [
            (
                TaskObjectKind::Pod,
                labelled::<Pod>(&self.client, namespace, TaskObjectKind::Pod).await,
            ),
            (
                TaskObjectKind::Secret,
                labelled::<Secret>(&self.client, namespace, TaskObjectKind::Secret).await,
            ),
            (
                TaskObjectKind::ConfigMap,
                labelled::<ConfigMap>(&self.client, namespace, TaskObjectKind::ConfigMap).await,
            ),
            (
                TaskObjectKind::PersistentVolumeClaim,
                labelled::<PersistentVolumeClaim>(
                    &self.client,
                    namespace,
                    TaskObjectKind::PersistentVolumeClaim,
                )
                .await,
            ),
            (
                TaskObjectKind::VolumeSnapshot,
                labelled_volume_snapshots(&self.client, namespace).await,
            ),
        ];
        let mut objects = Vec::new();
        let mut listed = false;
        let mut failure = None;
        for (kind, listing) in listings {
            match listing {
                Ok(found) => {
                    listed = true;
                    objects.extend(found);
                }
                Err(LaunchError::Kubernetes(kube::Error::Api(status)))
                    if status.code == 403 || status.code == 404 =>
                {
                    listed = true;
                    let first = self
                        .forbidden
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert((namespace.to_owned(), kind));
                    if first {
                        tracing::warn!(
                            %namespace,
                            ?kind,
                            code = status.code,
                            message = %status.message,
                            "task objects of this kind are not listable; skipping them"
                        );
                    }
                }
                Err(error) => {
                    tracing::warn!(%namespace, ?kind, error = %error, "task objects unlistable");
                    failure.get_or_insert(error);
                }
            }
        }
        match failure {
            Some(error) if !listed => Err(error),
            _ => Ok(objects),
        }
    }

    async fn delete_task_object(
        &self,
        namespace: &str,
        object: &TaskObject,
    ) -> Result<(), LaunchError> {
        let client = self.client.clone();
        match object.kind {
            TaskObjectKind::Pod => {
                delete(&Api::<Pod>::namespaced(client, namespace), &object.name).await
            }
            TaskObjectKind::Secret => {
                delete(&Api::<Secret>::namespaced(client, namespace), &object.name).await
            }
            TaskObjectKind::ConfigMap => {
                delete(
                    &Api::<ConfigMap>::namespaced(client, namespace),
                    &object.name,
                )
                .await
            }
            TaskObjectKind::PersistentVolumeClaim => {
                delete(
                    &Api::<PersistentVolumeClaim>::namespaced(client, namespace),
                    &object.name,
                )
                .await
            }
            TaskObjectKind::VolumeSnapshot => {
                self.delete_workspace_snapshot(namespace, &object.name)
                    .await
            }
        }
    }

    fn supports_workspace_pvc(&self) -> bool {
        true
    }

    async fn ensure_workspace_pvc(
        &self,
        namespace: &str,
        target: &crate::LaunchTarget,
        pvc: &str,
        storage_class: &str,
        size: &str,
        from_snapshot: Option<&str>,
    ) -> Result<(), LaunchError> {
        let pvcs: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
        if pvcs
            .get_opt(pvc)
            .await
            .map_err(LaunchError::Kubernetes)?
            .is_some()
        {
            return Ok(());
        }
        let manifest =
            manifest::workspace_pvc(namespace, target, pvc, storage_class, size, from_snapshot);
        create(&pvcs, &manifest).await?;
        Ok(())
    }

    async fn snapshot_workspace_pvc(
        &self,
        namespace: &str,
        target: &crate::LaunchTarget,
        pvc: &str,
        snapshot_name: &str,
        snapshot_class: &str,
        wait_ready: bool,
    ) -> Result<(), LaunchError> {
        let api = volume_snapshot_api(self.client.clone(), namespace);
        let obj =
            manifest::workspace_snapshot(namespace, target, pvc, snapshot_name, snapshot_class);
        match api.create(&PostParams::default(), &obj).await {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.is_already_exists() => {}
            Err(error) => return Err(create_error(error)),
        }
        if !wait_ready {
            return Ok(());
        }
        let deadline = Instant::now() + SNAPSHOT_READY_TIMEOUT;
        loop {
            let current = api
                .get(snapshot_name)
                .await
                .map_err(LaunchError::Kubernetes)?;
            if volume_snapshot_ready(&current) {
                return Ok(());
            }
            if let Some(err_msg) = volume_snapshot_error(&current) {
                return Err(LaunchError::Handle(format!(
                    "VolumeSnapshot {namespace}/{snapshot_name} failed: {err_msg}"
                )));
            }
            if Instant::now() >= deadline {
                return Err(LaunchError::Handle(format!(
                    "VolumeSnapshot {namespace}/{snapshot_name} did not become ready within {SNAPSHOT_READY_TIMEOUT:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn delete_workspace_pvc(&self, namespace: &str, pvc: &str) -> Result<(), LaunchError> {
        delete(
            &Api::<PersistentVolumeClaim>::namespaced(self.client.clone(), namespace),
            pvc,
        )
        .await
    }

    async fn delete_workspace_snapshot(
        &self,
        namespace: &str,
        snapshot_name: &str,
    ) -> Result<(), LaunchError> {
        let api = volume_snapshot_api(self.client.clone(), namespace);
        match api.delete(snapshot_name, &DeleteParams::default()).await {
            Ok(_) => Ok(()),
            Err(kube::Error::Api(status)) if status.is_not_found() => Ok(()),
            Err(error) => Err(LaunchError::Kubernetes(error)),
        }
    }
}

fn volume_snapshot_api(client: Client, namespace: &str) -> Api<DynamicObject> {
    let ar = ApiResource::from_gvk(&GroupVersionKind::gvk(
        "snapshot.storage.k8s.io",
        "v1",
        "VolumeSnapshot",
    ));
    Api::namespaced_with(client, namespace, &ar)
}

async fn labelled_volume_snapshots(
    client: &Client,
    namespace: &str,
) -> Result<Vec<TaskObject>, LaunchError> {
    let api = volume_snapshot_api(client.clone(), namespace);
    let list = api
        .list(&ListParams::default().labels(manifest::LABEL_TASK))
        .await
        .map_err(LaunchError::Kubernetes)?;
    Ok(list
        .items
        .into_iter()
        .filter_map(|object| {
            let task = object.labels().get(manifest::LABEL_TASK)?.clone();
            Some(TaskObject {
                kind: TaskObjectKind::VolumeSnapshot,
                name: object.name_any(),
                task,
            })
        })
        .collect())
}

fn volume_snapshot_ready(snapshot: &DynamicObject) -> bool {
    snapshot
        .data
        .get("status")
        .and_then(|status| status.get("readyToUse"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

fn volume_snapshot_error(snapshot: &DynamicObject) -> Option<String> {
    snapshot
        .data
        .get("status")
        .and_then(|status| status.get("error"))
        .and_then(|err| err.get("message"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// The objects of kind `K` in `namespace` that carry the task label.
async fn labelled<K>(
    client: &Client,
    namespace: &str,
    kind: TaskObjectKind,
) -> Result<Vec<TaskObject>, LaunchError>
where
    K: Resource<Scope = k8s_openapi::NamespaceResourceScope>
        + Clone
        + serde::de::DeserializeOwned
        + std::fmt::Debug,
    K::DynamicType: Default,
{
    let list = Api::<K>::namespaced(client.clone(), namespace)
        .list(&ListParams::default().labels(manifest::LABEL_TASK))
        .await
        .map_err(LaunchError::Kubernetes)?;
    Ok(list
        .items
        .into_iter()
        .filter_map(|object| {
            let task = object.labels().get(manifest::LABEL_TASK)?.clone();
            Some(TaskObject {
                kind,
                name: object.name_any(),
                task,
            })
        })
        .collect())
}

impl KataPodBackend {
    /// One sidecar exec, read to the end, without a time bound.
    ///
    /// `stdin`, when given, is written to the command's standard input. It is
    /// NOT closed: closing a `v4.channel.k8s.io` stdin makes kube-client shut
    /// the whole WebSocket, which drops the status frame the exit code
    /// arrives in. The writer stays open until the status was received, so
    /// the command must stop reading on its own (`install-grants` ends at the
    /// first newline). Credentials MUST travel this way, never in `args`: the
    /// exec argv is part of the apiserver request URI and reaches audit logs.
    async fn exec(
        &self,
        handle: &Handle,
        args: &[String],
        stdin: Option<&[u8]>,
    ) -> Result<std::process::Output, LaunchError> {
        self.exec_in_container(handle, SIDECAR_CONTAINER, args, stdin)
            .await
    }

    /// Probes `daimyo-sidecar capabilities` with a bounded timeout, treating
    /// timeout or exec failure as a legacy sidecar (`Ok(false)`) while
    /// propagating `PodVanished` (R3 New 2).
    async fn probe_scoped_git_with_timeout(
        &self,
        handle: &Handle,
        timeout: Duration,
    ) -> Result<bool, LaunchError> {
        match tokio::time::timeout(
            timeout,
            self.exec(handle, &["capabilities".to_owned()], None),
        )
        .await
        {
            Ok(Ok(out)) => {
                let text = String::from_utf8_lossy(&out.stdout);
                Ok(out.status.success()
                    && text
                        .split_whitespace()
                        .any(|cap| cap == "scoped-git-writes"))
            }
            Ok(Err(LaunchError::PodVanished(msg))) => Err(LaunchError::PodVanished(msg)),
            Ok(Err(_)) | Err(_) => Ok(false),
        }
    }

    async fn exec_in_container(
        &self,
        handle: &Handle,
        container: &str,
        args: &[String],
        stdin: Option<&[u8]>,
    ) -> Result<std::process::Output, LaunchError> {
        use kube::api::AttachParams;
        use tokio::io::AsyncWriteExt;

        let handle = PodHandle::from_handle(handle)?;
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &handle.namespace);
        let mut attached = pods
            .exec(
                &handle.pod,
                manifest::sidecar_argv(args),
                &AttachParams {
                    container: Some(container.to_owned()),
                    stdin: stdin.is_some(),
                    stdout: true,
                    stderr: true,
                    tty: false,
                    ..AttachParams::default()
                },
            )
            .await
            .map_err(LaunchError::Kubernetes)?;
        let writer = attached.stdin();
        let send = async {
            let (Some(bytes), Some(mut writer)) = (stdin, writer) else {
                return Ok(None);
            };
            writer
                .write_all(bytes)
                .await
                .map_err(|err| LaunchError::Handle(format!("sidecar stdin: {err}")))?;
            writer
                .flush()
                .await
                .map_err(|err| LaunchError::Handle(format!("sidecar stdin: {err}")))?;
            // Handed back, not dropped: it lives until the status arrived.
            Ok::<_, LaunchError>(Some(writer))
        };
        // Both output streams are drained together with the stdin write: the
        // exec multiplexes them over one connection, so a full, unread stderr
        // would stall stdout, and a command that exits early must still have
        // its stderr read.
        let (sent, drained) = tokio::join!(send, async {
            tokio::try_join!(
                drain(attached.stdout(), "stdout"),
                drain(attached.stderr(), "stderr"),
            )
        },);
        let (stdout, stderr) = drained?;
        let status = attached
            .take_status()
            .ok_or_else(|| LaunchError::Handle("exec returned no status channel".to_owned()))?;
        let status = status
            .await
            .ok_or_else(|| LaunchError::Handle("exec status channel closed".to_owned()))?;
        match exit_code(&status) {
            Some(0) => {}
            Some(code) => {
                let detail = String::from_utf8_lossy(&stderr);
                return Err(LaunchError::Handle(format!(
                    "sidecar exited {code}: {detail}"
                )));
            }
            None => {
                let detail = String::from_utf8_lossy(&stderr);
                return Err(LaunchError::Handle(format!(
                    "sidecar exec failed: {}: {detail}",
                    status.message.as_deref().unwrap_or("no exit code reported")
                )));
            }
        }
        // The stdin writer is released only now that the status was read.
        drop(sent?);
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout,
            stderr,
        })
    }

    /// The exact bytes the sidecar enforces (`daimyo-sidecar read-grants`):
    /// the live copy when a renewal installed one, else the Secret mount.
    /// The Secret object itself lags behind a renewal and is never consulted.
    /// The bytes are credentials; no error here quotes them.
    async fn read_effective_grants(&self, handle: &Handle) -> Result<Vec<u8>, LaunchError> {
        let args = ["read-grants".to_owned()];
        let output = tokio::time::timeout(READ_GRANTS_TIMEOUT, self.exec(handle, &args, None))
            .await
            .map_err(|_| LaunchError::ExecTimeout(READ_GRANTS_TIMEOUT))??;
        Ok(output.stdout)
    }

    /// Creates the Secret, the ConfigMap and the pod, then waits for readiness.
    async fn launch(
        &self,
        objects: &manifest::TaskObjects,
        handle: &PodHandle,
        labels: LaunchLabels<'_>,
    ) -> Result<Url, LaunchError> {
        let mut clock = StageClock::new(Instant::now());
        let namespace = &handle.namespace;
        let secrets = Api::<Secret>::namespaced(self.client.clone(), namespace);
        match secrets
            .create(&PostParams::default(), &objects.secret)
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.is_already_exists() => {
                // Keep the reserved UID: replacing this object invalidates tokens.
                let secret = secrets
                    .get(&objects.secret.name_any())
                    .await
                    .map_err(LaunchError::Kubernetes)?;
                if secret.data != objects.secret.data {
                    let patch = serde_json::json!({ "data": objects.secret.data });
                    secrets
                        .patch(
                            &secret.name_any(),
                            &PatchParams::default(),
                            &Patch::Merge(&patch),
                        )
                        .await
                        .map_err(LaunchError::Kubernetes)?;
                }
            }
            Err(error) => return Err(create_error(error)),
        }
        create(
            &Api::<ConfigMap>::namespaced(self.client.clone(), namespace),
            &objects.config_map,
        )
        .await?;
        create(
            &Api::<Pod>::namespaced(self.client.clone(), namespace),
            &objects.pod,
        )
        .await?;
        clock.mark(0, Instant::now());
        let url = self.wait_ready(handle, &mut clock).await?;
        if let Some(observer) = &self.observer {
            for (stage, elapsed) in clock.stages(Instant::now()) {
                observer.launch_stage(labels, stage, elapsed);
            }
        }
        Ok(url)
    }

    async fn remove_workload(&self, handle: &PodHandle) -> Result<(), LaunchError> {
        delete_with_params(
            &Api::<Pod>::namespaced(self.client.clone(), &handle.namespace),
            &handle.pod,
            &DeleteParams {
                grace_period_seconds: Some(0),
                ..Default::default()
            },
        )
        .await?;
        delete(
            &Api::<ConfigMap>::namespaced(self.client.clone(), &handle.namespace),
            &handle.config_map,
        )
        .await
    }

    /// Deletes the pod, the Secret and the ConfigMap; missing ones are fine.
    ///
    /// Returns only once the pod has left the apiserver (see
    /// [`Self::delete_pod_and_wait`]).
    async fn remove(&self, handle: &PodHandle) -> Result<(), LaunchError> {
        let namespace = &handle.namespace;
        self.delete_pod_and_wait(namespace, &handle.pod).await?;
        delete(
            &Api::<Secret>::namespaced(self.client.clone(), namespace),
            &handle.secret,
        )
        .await?;
        delete(
            &Api::<ConfigMap>::namespaced(self.client.clone(), namespace),
            &handle.config_map,
        )
        .await?;
        Ok(())
    }

    /// Deletes the pod gracefully and waits until the apiserver no longer has
    /// it.
    ///
    /// A terminating pod's sidecar runs one last journal sync on SIGTERM
    /// (§8.7), rewriting the journal manifest. A relaunch under the same name
    /// must not start before that lands: its `create` would answer with the
    /// terminating pod, and the restore URLs it was handed would name a chain
    /// the old sidecar is still extending. Past the pod's grace period plus
    /// [`TERMINATION_MARGIN`] the kubelet has killed its containers, so the
    /// object is force-deleted (bound to its UID) and the wait ends.
    async fn delete_pod_and_wait(&self, namespace: &str, name: &str) -> Result<(), LaunchError> {
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
        let terminating = match pods.delete(name, &DeleteParams::default()).await {
            // A pod object back means the apiserver keeps it while it terminates;
            // a Status means it is already gone.
            Ok(deleted) => match deleted.left() {
                Some(pod) => pod,
                None => return Ok(()),
            },
            Err(kube::Error::Api(status)) if status.is_not_found() => return Ok(()),
            Err(error) => return Err(LaunchError::Kubernetes(error)),
        };
        let uid = terminating.metadata.uid.clone();
        let grace = terminating
            .metadata
            .deletion_grace_period_seconds
            .or_else(|| {
                terminating
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.termination_grace_period_seconds)
            })
            .and_then(|seconds| u64::try_from(seconds).ok())
            .map_or(DEFAULT_TERMINATION_GRACE, Duration::from_secs);
        let deadline = Instant::now() + grace + TERMINATION_MARGIN;
        loop {
            match pods.get_opt(name).await.map_err(LaunchError::Kubernetes)? {
                None => return Ok(()),
                // Another pod under the same name: the one deleted here is gone.
                Some(pod) if pod.metadata.uid != uid => return Ok(()),
                Some(_) => {}
            }
            if Instant::now() >= deadline {
                tracing::warn!(
                    pod = name,
                    namespace,
                    ?grace,
                    "the pod outlived its termination grace; force-deleting it"
                );
                let force = DeleteParams {
                    grace_period_seconds: Some(0),
                    preconditions: Some(Preconditions {
                        uid,
                        resource_version: None,
                    }),
                    ..DeleteParams::default()
                };
                return match pods.delete(name, &force).await {
                    Ok(_) => Ok(()),
                    // Gone meanwhile, or the name now holds another pod.
                    Err(kube::Error::Api(status))
                        if status.is_not_found() || status.code == 409 =>
                    {
                        Ok(())
                    }
                    Err(error) => Err(LaunchError::Kubernetes(error)),
                };
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Polls the pod every second until it has an IP and both containers are
    /// up, then probes the agent's `/readyz` directly (P5).
    async fn wait_ready(
        &self,
        handle: &PodHandle,
        clock: &mut StageClock,
    ) -> Result<Url, LaunchError> {
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &handle.namespace);
        // A task whose deadline arrives first stops waiting then: the engine
        // times it out instead of letting the pod start late (§8.5).
        let until_deadline = (handle.deadline - Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        let budget = self.start_timeout.min(until_deadline);
        let deadline = Instant::now() + budget;
        loop {
            let pending = match pods.get(&handle.pod).await {
                // Deleted while waiting: its containers may still be exiting,
                // but nothing can start on it, so the task is lost now (§8.7).
                Ok(pod) if pod.metadata.deletion_timestamp.is_some() => {
                    return Err(LaunchError::PodVanished(handle.pod.clone()));
                }
                Ok(pod) if pod_failed(&pod) && restore_failure(&pod).is_none() => {
                    return Err(start_error(
                        handle,
                        self.start_timeout,
                        &failure_detail(&pod),
                    ));
                }
                Ok(pod) => {
                    clock.see(&pod, Instant::now());
                    if let Some(mut error) = restore_failure(&pod) {
                        if let LaunchError::Restore {
                            container, detail, ..
                        } = &mut error
                        {
                            let params = kube::api::LogParams {
                                container: Some(container.clone()),
                                tail_lines: Some(20),
                                limit_bytes: Some(8192),
                                ..Default::default()
                            };
                            if let Ok(logs) = pods.logs(&handle.pod, &params).await {
                                detail.push_str(": ");
                                detail.push_str(logs.trim());
                            }
                        }
                        return Err(error);
                    }
                    if let Some(url) = self.probe_if_running(&pod, handle).await? {
                        return Ok(url);
                    }
                    pod_pending(&pod)
                }
                // This start created the pod and a read after a successful
                // create sees it, so a not-found answer means it is gone.
                Err(kube::Error::Api(status)) if status.is_not_found() => {
                    return Err(LaunchError::PodVanished(handle.pod.clone()));
                }
                Err(error) => return Err(LaunchError::Kubernetes(error)),
            };
            if Instant::now() >= deadline {
                if pending {
                    return Err(LaunchError::Capacity(format!(
                        "pod {} is still pending after {budget:?}",
                        handle.pod
                    )));
                }
                return Err(start_error(
                    handle,
                    self.start_timeout,
                    "timed out waiting for /readyz",
                ));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Probes `/readyz` once the pod is running with an IP; `Ok(None)` means
    /// "not yet, poll again".
    async fn probe_if_running(
        &self,
        pod: &Pod,
        handle: &PodHandle,
    ) -> Result<Option<Url>, LaunchError> {
        let Some(ip) = pod_ip(pod) else {
            return Ok(None);
        };
        if !containers_started(pod) {
            return Ok(None);
        }
        let url = agent_url(ip, handle.agent_port)
            .map_err(|detail| start_error(handle, self.start_timeout, detail.as_str()))?;
        if self.ready(&url).await? {
            Ok(Some(url))
        } else {
            Ok(None)
        }
    }

    /// `GET {base}/readyz`, true only on a 2xx answer.
    async fn ready(&self, base: &Url) -> Result<bool, LaunchError> {
        let url = base.join("readyz").expect("readyz is a valid path");
        match self.http.get(url).send().await {
            Ok(response) => Ok(response.status().is_success()),
            // The pod IP is allocated before the process listens.
            Err(error) if error.is_connect() || error.is_timeout() => Ok(false),
            Err(error) => Err(LaunchError::Probe(error)),
        }
    }
}

/// Lowercase hex SHA-256: the compare-and-swap token `install-grants` checks
/// against the exact bytes it finds in force.
fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Reads one exec stream to its end; an absent stream reads empty.
async fn drain(
    reader: Option<impl tokio::io::AsyncRead + Unpin>,
    name: &str,
) -> Result<Vec<u8>, LaunchError> {
    use tokio::io::AsyncReadExt;

    let mut bytes = Vec::new();
    if let Some(mut reader) = reader {
        reader
            .read_to_end(&mut bytes)
            .await
            .map_err(|err| LaunchError::Handle(format!("sidecar {name}: {err}")))?;
    }
    Ok(bytes)
}

/// The exit code an exec's closing status frame reports.
///
/// The frame is a `metav1.Status`: `status` is `"Success"` when the command
/// exited 0; on `"Failure"` with reason `NonZeroExitCode` the code is the
/// message of the `ExitCode` cause. `None` is a failure that carries no
/// exit code: the exec itself failed (no such container, a broken stream).
pub(crate) fn exit_code(
    status: &k8s_openapi::apimachinery::pkg::apis::meta::v1::Status,
) -> Option<i32> {
    if status.status.as_deref() == Some("Success") {
        return Some(0);
    }
    status
        .details
        .as_ref()?
        .causes
        .as_ref()?
        .iter()
        .find(|cause| cause.reason.as_deref() == Some("ExitCode"))?
        .message
        .as_deref()?
        .trim()
        .parse()
        .ok()
}

fn start_error(handle: &PodHandle, timeout: Duration, detail: &str) -> LaunchError {
    LaunchError::Start {
        task: handle.pod.clone(),
        timeout,
        detail: detail.to_owned(),
    }
}

fn secret_binding(secret: &Secret) -> Result<SecretBinding, LaunchError> {
    let uid = secret
        .metadata
        .uid
        .clone()
        .filter(|uid| !uid.is_empty())
        .ok_or_else(|| LaunchError::Handle("grants Secret has no UID".to_owned()))?;
    Ok(SecretBinding {
        name: secret.name_any(),
        uid,
    })
}

/// Creates `object`, treating "already exists" as success so a retried start
/// converges.
async fn create<K>(api: &Api<K>, object: &K) -> Result<K, LaunchError>
where
    K: Resource + Clone + serde::de::DeserializeOwned + serde::Serialize + std::fmt::Debug,
{
    match api.create(&PostParams::default(), object).await {
        Ok(created) => Ok(created),
        Err(kube::Error::Api(status)) if status.is_already_exists() => {
            let name = object.meta().name.clone().unwrap_or_default();
            api.get(&name).await.map_err(LaunchError::Kubernetes)
        }
        Err(error) => Err(create_error(error)),
    }
}

/// Maps a rejected create: a `ResourceQuota` admission denial ("exceeded
/// quota", 403) is a transient lack of capacity, never a broken task; every
/// other rejection is a Kubernetes error.
pub(crate) fn create_error(error: kube::Error) -> LaunchError {
    match error {
        kube::Error::Api(status)
            if status.code == 403 && status.message.contains("exceeded quota") =>
        {
            LaunchError::Capacity(status.message.clone())
        }
        error => LaunchError::Kubernetes(error),
    }
}

/// Deletes `name`, treating "not found" as success.
async fn delete<K>(api: &Api<K>, name: &str) -> Result<(), LaunchError>
where
    K: Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
{
    delete_with_params(api, name, &DeleteParams::default()).await
}

/// The object called `name`, if there is one.
async fn found<K>(
    api: &Api<K>,
    kind: TaskObjectKind,
    name: String,
) -> Result<Option<FoundObject>, LaunchError>
where
    K: Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
{
    let object = api.get_opt(&name).await.map_err(LaunchError::Kubernetes)?;
    Ok(object
        .and_then(|object| object.meta().uid.clone())
        .map(|uid| FoundObject { kind, name, uid }))
}

/// Deletes `name` while it is still the object `uid` names; gone, or replaced
/// by another object, is success.
async fn delete_exactly<K>(
    api: &Api<K>,
    name: &str,
    uid: &str,
    grace_period_seconds: Option<u32>,
) -> Result<(), LaunchError>
where
    K: Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
{
    let params = DeleteParams {
        grace_period_seconds,
        preconditions: Some(Preconditions {
            uid: Some(uid.to_owned()),
            resource_version: None,
        }),
        ..DeleteParams::default()
    };
    match delete_with_params(api, name, &params).await {
        Err(LaunchError::Kubernetes(kube::Error::Api(status))) if status.code == 409 => Ok(()),
        deleted => deleted,
    }
}

async fn delete_with_params<K>(
    api: &Api<K>,
    name: &str,
    params: &DeleteParams,
) -> Result<(), LaunchError>
where
    K: Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug,
{
    match api.delete(name, params).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(status)) if status.is_not_found() => Ok(()),
        Err(error) => Err(LaunchError::Kubernetes(error)),
    }
}

fn pod_ip(pod: &Pod) -> Option<&str> {
    pod.status
        .as_ref()
        .and_then(|status| status.pod_ip.as_deref())
        .filter(|ip| !ip.is_empty())
}

/// Both containers have started: the sidecar reports ready and the agent is
/// running. The agent's own `/readyz` is checked separately.
fn containers_started(pod: &Pod) -> bool {
    let statuses = pod
        .status
        .as_ref()
        .and_then(|status| status.container_statuses.as_deref());
    let Some(statuses) = statuses else {
        return false;
    };
    let agent_running = statuses.iter().any(|status| {
        status.name == AGENT_CONTAINER
            && status
                .state
                .as_ref()
                .is_some_and(|state| state.running.is_some())
    });
    let sidecar_ready = pod
        .status
        .as_ref()
        .and_then(|status| status.init_container_statuses.as_deref())
        .is_some_and(|statuses| {
            statuses
                .iter()
                .any(|status| status.name == SIDECAR_CONTAINER && status.ready)
        });
    agent_running && sidecar_ready
}

/// Only an unplaced Pending pod represents cluster capacity. Scheduled pods
/// (including image pulls and container configuration failures) fail readiness.
pub(crate) fn pod_pending(pod: &Pod) -> bool {
    let Some(status) = &pod.status else {
        return false;
    };
    if status.phase.as_deref() != Some("Pending")
        || pod
            .spec
            .as_ref()
            .and_then(|spec| spec.node_name.as_ref())
            .is_some()
        || status
            .conditions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|condition| {
                condition.type_ == "PodScheduled"
                    && (condition.status == "True"
                        || condition
                            .reason
                            .as_deref()
                            .is_some_and(|reason| reason != "Unschedulable"))
            })
    {
        return false;
    }
    // Container waiting reasons are not placement failures, including those
    // on the native sidecar in initContainerStatuses.
    !status
        .container_statuses
        .as_deref()
        .unwrap_or_default()
        .iter()
        .chain(
            status
                .init_container_statuses
                .as_deref()
                .unwrap_or_default(),
        )
        .any(|container| {
            container.state.as_ref().is_some_and(|state| {
                state.running.is_some()
                    || state.terminated.is_some()
                    || state
                        .waiting
                        .as_ref()
                        .and_then(|waiting| waiting.reason.as_deref())
                        .is_some()
            })
        })
}

/// Restartable init containers retain the previous exit while backing off.
/// Inspect both states, otherwise a corrupt archive loops until readiness timeout.
pub(crate) fn restore_failure(pod: &Pod) -> Option<LaunchError> {
    let statuses = pod.status.as_ref()?.init_container_statuses.as_ref()?;
    for container in statuses {
        if !matches!(
            container.name.as_str(),
            "restore-workspace" | "restore-journal" | BOOTSTRAP_CONTAINER
        ) {
            continue;
        }
        if container
            .state
            .as_ref()
            .and_then(|state| state.terminated.as_ref())
            .is_some_and(|exit| exit.exit_code == 0)
        {
            continue;
        }
        for state in [container.state.as_ref(), container.last_state.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(exit) = &state.terminated
                && exit.exit_code != 0
            {
                return Some(LaunchError::Restore {
                    container: container.name.clone(),
                    exit_code: exit.exit_code,
                    detail: exit
                        .message
                        .clone()
                        .or_else(|| exit.reason.clone())
                        .unwrap_or_else(|| {
                            "restore init container exited unsuccessfully".to_owned()
                        }),
                });
            }
        }
    }
    None
}

fn pod_failed(pod: &Pod) -> bool {
    let phase = pod
        .status
        .as_ref()
        .and_then(|status| status.phase.as_deref());
    if matches!(phase, Some("Failed" | "Succeeded")) {
        return true;
    }
    terminated(pod).is_some_and(|state| state.exit_code != 0)
}

/// Whether the agent container has terminated, whatever its exit code. Its
/// sidecar may still run; the agent is what a session's turns need.
fn agent_exited(pod: &Pod) -> bool {
    terminated(pod).is_some()
}

fn terminated(pod: &Pod) -> Option<&ContainerStateTerminated> {
    pod.status
        .as_ref()
        .and_then(|status| status.container_statuses.as_deref())
        .and_then(|statuses| {
            statuses.iter().find_map(|status| {
                (status.name == AGENT_CONTAINER)
                    .then(|| {
                        status
                            .state
                            .as_ref()
                            .and_then(|state| state.terminated.as_ref())
                    })
                    .flatten()
            })
        })
}

fn live_inputs_args(files: &serde_json::Value) -> Vec<String> {
    vec![
        "inputs".into(),
        "--live".into(),
        "--list".into(),
        files.to_string(),
    ]
}

fn classify_live_inputs_exec_error(error: LaunchError) -> LaunchError {
    if let LaunchError::Handle(detail) = &error {
        // --live must be first: old inputs parsers reject it before any
        // filesystem or network effects, unlike an unknown top-level command.
        if !detail.contains("delivering inputs:")
            && detail.contains("unknown inputs argument --live")
        {
            return LaunchError::InputsUnsupported;
        }
    }
    error
}

fn install_grants_args(expected: &str, use_wait_drain: bool) -> Vec<String> {
    let mut args = vec![
        "install-grants".to_owned(),
        "--expected-sha256".to_owned(),
        expected.to_owned(),
    ];
    if use_wait_drain {
        args.push("--wait-drain".to_owned());
    }
    args
}

/// Detects the error emitted by a pre-deploy (`origin/main`) `install-grants`
/// parser that only accepts the 2-argument form `--expected-sha256 <hex>`.
fn is_legacy_install_grants_arg_error(error: &LaunchError) -> bool {
    match error {
        LaunchError::Handle(detail) => {
            detail.contains("usage: install-grants --expected-sha256")
                || detail.contains("unexpected argument --wait-drain")
        }
        _ => false,
    }
}

enum WaitPollError {
    Vanished(String),
    Transient(LaunchError),
}

fn extract_agent_exit_code(pod: &Pod) -> Option<i32> {
    if let Some(statuses) = pod
        .status
        .as_ref()
        .and_then(|s| s.container_statuses.as_ref())
        && let Some(agent) = statuses.iter().find(|c| c.name == AGENT_CONTAINER)
        && let Some(term) = agent.state.as_ref().and_then(|s| s.terminated.as_ref())
    {
        return Some(term.exit_code);
    }
    if let Some(phase) = pod.status.as_ref().and_then(|s| s.phase.as_deref())
        && matches!(phase, "Succeeded" | "Failed")
    {
        return Some(if phase == "Succeeded" { 0 } else { 1 });
    }
    None
}

async fn wait_for_agent_exit<F, Fut>(
    mut poll: F,
    base_interval: Duration,
    max_consecutive_errors: usize,
) -> Result<i32, LaunchError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<i32>, WaitPollError>>,
{
    let mut consecutive_errors = 0usize;
    loop {
        match poll().await {
            Ok(Some(code)) => return Ok(code),
            Ok(None) => {
                consecutive_errors = 0;
                tokio::time::sleep(base_interval).await;
            }
            Err(WaitPollError::Vanished(msg)) => {
                return Err(LaunchError::PodVanished(msg));
            }
            Err(WaitPollError::Transient(err)) => {
                consecutive_errors += 1;
                if consecutive_errors >= max_consecutive_errors.max(1) {
                    return Err(err);
                }
                tracing::warn!(
                    error = %err,
                    attempt = consecutive_errors,
                    max = max_consecutive_errors,
                    "transient error polling command pod; retrying"
                );
                let shift = (consecutive_errors.saturating_sub(1)).min(4) as u32;
                let backoff = base_interval
                    .saturating_mul(1u32 << shift)
                    .min(Duration::from_secs(5));
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

/// Retries `daimyo-sidecar read-result` across transient Kubernetes API / exec
/// errors after the command container has already exited, failing fast on
/// `PodVanished` (404/410) or deterministic non-zero `read-result` validation
/// failures (R2 §2.4).
async fn read_result_with_retry<F, Fut>(
    mut attempt_fn: F,
    base_backoff: Duration,
    max_attempts: usize,
) -> Result<std::process::Output, LaunchError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<std::process::Output, LaunchError>>,
{
    let limit = max_attempts.max(1);
    for attempt in 1..=limit {
        match attempt_fn().await {
            Ok(out) => return Ok(out),
            Err(LaunchError::PodVanished(msg)) => return Err(LaunchError::PodVanished(msg)),
            Err(LaunchError::Kubernetes(kube::Error::Api(status)))
                if status.is_not_found() || status.code == 410 =>
            {
                return Err(LaunchError::PodVanished(status.message));
            }
            Err(LaunchError::Handle(msg)) if msg.contains("sidecar exited") => {
                // Deterministic rejection from `read-result` (e.g., symlink or oversize).
                return Err(LaunchError::Handle(msg));
            }
            Err(err) => {
                if attempt >= limit {
                    return Err(err);
                }
                tracing::warn!(
                    error = %err,
                    attempt,
                    max = limit,
                    "transient error capturing command result; retrying"
                );
                let shift = (attempt.saturating_sub(1)).min(4) as u32;
                let backoff = base_backoff
                    .saturating_mul(1u32 << shift)
                    .min(Duration::from_secs(2));
                tokio::time::sleep(backoff).await;
            }
        }
    }
    unreachable!("loop always returns on attempt == limit")
}

#[derive(Debug, PartialEq)]
struct CapturedResult {
    digest: Option<String>,
    bytes: Option<u64>,
    value: Option<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ReadResultEnvelope {
    Missing,
    Ok {
        bytes: u64,
        sha256: String,
        hex: String,
    },
}

fn parse_captured_result(stdout: &[u8]) -> Result<CapturedResult, LaunchError> {
    let env: ReadResultEnvelope = serde_json::from_slice(stdout)
        .map_err(|err| LaunchError::Handle(format!("invalid read-result envelope: {err}")))?;
    match env {
        ReadResultEnvelope::Missing => Ok(CapturedResult {
            digest: None,
            bytes: None,
            value: None,
        }),
        ReadResultEnvelope::Ok { bytes, sha256, hex } => {
            if bytes as usize > daimyo_types::command_task::COMMAND_RESULT_MAX_BYTES {
                return Err(LaunchError::Handle(format!(
                    "command result exceeded {} byte limit",
                    daimyo_types::command_task::COMMAND_RESULT_MAX_BYTES
                )));
            }
            let raw = hex::decode(&hex)
                .map_err(|err| LaunchError::Handle(format!("invalid result hex payload: {err}")))?;
            if raw.len() > daimyo_types::command_task::COMMAND_RESULT_MAX_BYTES {
                return Err(LaunchError::Handle(format!(
                    "command result exceeded {} byte limit",
                    daimyo_types::command_task::COMMAND_RESULT_MAX_BYTES
                )));
            }
            if raw.len() as u64 != bytes {
                return Err(LaunchError::Handle(format!(
                    "captured result byte count mismatch ({} != {bytes})",
                    raw.len()
                )));
            }
            let computed = hex::encode(Sha256::digest(&raw));
            if computed != sha256 {
                return Err(LaunchError::Handle(format!(
                    "captured result sha256 mismatch (computed {computed}, reported {sha256})"
                )));
            }
            let value = match serde_json::from_slice::<serde_json::Value>(&raw) {
                Ok(json) => json,
                Err(_) => {
                    let text = String::from_utf8(raw).map_err(|_| {
                        LaunchError::Handle(
                            "captured command result is neither valid JSON nor UTF-8".to_owned(),
                        )
                    })?;
                    serde_json::Value::String(text)
                }
            };
            Ok(CapturedResult {
                digest: Some(computed),
                bytes: Some(bytes),
                value: Some(value),
            })
        }
    }
}

#[cfg(test)]
async fn check_inputs_response(
    response: reqwest::Response,
    files: &serde_json::Value,
) -> Result<(), LaunchError> {
    let status = response.status().as_u16();
    let body = if status == 200 {
        response
            .json()
            .await
            .map_err(|_| LaunchError::Inputs("invalid sidecar response".into()))?
    } else {
        response.json().await.unwrap_or(serde_json::Value::Null)
    };
    parse_live_inputs_response(status, body, files)
}

/// Validate the complete per-file acknowledgement before delivering a turn.
fn parse_live_inputs_response(
    status: u16,
    body: serde_json::Value,
    files: &serde_json::Value,
) -> Result<(), LaunchError> {
    match status {
        404 | 405 | 501 => return Err(LaunchError::InputsUnsupported),
        400 if files.is_object()
            && body
                .get("error")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|e| e.contains("expected input list")) =>
        {
            // A pre-deploy sidecar only parses the legacy array form and rejects
            // the verified object envelope with 400; fall back to pod restart.
            return Err(LaunchError::InputsUnsupported);
        }
        200 => {}
        status => {
            if let Some(detail) = body.get("error").and_then(serde_json::Value::as_str) {
                return Err(LaunchError::Inputs(format!(
                    "sidecar answered HTTP {status}: {detail}"
                )));
            }
            return Err(LaunchError::Inputs(format!(
                "sidecar answered HTTP {status}"
            )));
        }
    }
    #[derive(Deserialize)]
    struct FileResult {
        path: String,
        bytes: u64,
        error: Option<String>,
    }
    #[derive(Deserialize)]
    struct Results {
        files: Vec<FileResult>,
    }
    let result: Results = serde_json::from_value(body)
        .map_err(|_| LaunchError::Inputs("invalid sidecar response".into()))?;
    let expected = files
        .as_array()
        .or_else(|| files.get("files").and_then(serde_json::Value::as_array))
        .ok_or_else(|| LaunchError::Inputs("inputs are not a list".into()))?;
    if result.files.len() != expected.len() {
        return Err(LaunchError::Inputs("incomplete sidecar response".into()));
    }
    for (file, expected) in result.files.iter().zip(expected) {
        if expected["path"].as_str() != Some(file.path.as_str()) {
            return Err(LaunchError::Inputs("sidecar response path mismatch".into()));
        }
        if let Some(error) = &file.error {
            return Err(LaunchError::Inputs(format!("{}: {error}", file.path)));
        }
        let _ = file.bytes;
    }
    Ok(())
}

fn failure_detail(pod: &Pod) -> String {
    match terminated(pod) {
        Some(state) => format!(
            "agent exited {} ({})",
            state.exit_code,
            state.reason.as_deref().unwrap_or("no reason")
        ),
        None => format!(
            "pod phase {}",
            pod.status
                .as_ref()
                .and_then(|status| status.phase.as_deref())
                .unwrap_or("unknown")
        ),
    }
}

/// A malformed pod IP is a broken handle, not a start failure.
impl From<String> for LaunchError {
    fn from(detail: String) -> Self {
        LaunchError::Handle(detail)
    }
}

#[cfg(test)]
mod pod_state_tests {
    use super::*;
    use k8s_openapi::api::core::v1::{ContainerState, ContainerStatus, PodStatus};

    fn pod_from(value: serde_json::Value) -> Pod {
        serde_json::from_value(value).expect("the pod parses")
    }

    #[test]
    fn stage_clock_gives_each_stage_its_own_span() {
        let start = Instant::now();
        let at = |millis: u64| start + Duration::from_millis(millis);
        let mut clock = StageClock::new(start);
        clock.mark(0, at(100));
        // Unplaced: nothing beyond `created` is stamped.
        clock.see(
            &pod_from(serde_json::json!({"status": {"phase": "Pending"}})),
            at(200),
        );
        clock.see(
            &pod_from(serde_json::json!({"spec": {"nodeName": "n", "containers": []}})),
            at(1_100),
        );
        clock.see(
            &pod_from(serde_json::json!({
                "spec": {"nodeName": "n", "containers": []},
                "status": {"podIP": "10.0.0.1"}
            })),
            at(3_100),
        );
        clock.see(
            &pod_from(serde_json::json!({
                "spec": {"nodeName": "n", "containers": []},
                "status": {"podIP": "10.0.0.1", "conditions": [
                    {"type": "Initialized", "status": "True"}
                ]}
            })),
            at(3_600),
        );
        let stages = clock.stages(at(4_000));
        let millis: Vec<(&str, u128)> = stages
            .iter()
            .map(|(stage, elapsed)| (*stage, elapsed.as_millis()))
            .collect();
        assert_eq!(
            millis,
            vec![
                ("create", 100),
                ("schedule", 1_000),
                ("sandbox", 2_000),
                ("init", 500),
                // Never seen started before `/readyz` answered: the span
                // from `Initialized` falls to `containers`, and `ready` is 0.
                ("containers", 400),
                ("ready", 0),
            ]
        );
    }

    #[test]
    fn stage_clock_stamps_skipped_milestones_together() {
        let start = Instant::now();
        let at = |millis: u64| start + Duration::from_millis(millis);
        let mut clock = StageClock::new(start);
        clock.mark(0, at(50));
        // The first poll already finds the pod initialized.
        clock.see(
            &pod_from(serde_json::json!({
                "spec": {"nodeName": "n", "containers": []},
                "status": {"conditions": [{"type": "Initialized", "status": "True"}]}
            })),
            at(2_050),
        );
        let stages = clock.stages(at(2_300));
        let millis: Vec<u128> = stages
            .iter()
            .map(|(_, elapsed)| elapsed.as_millis())
            .collect();
        assert_eq!(millis, vec![50, 2_000, 0, 0, 250, 0]);
        assert_eq!(stages.map(|(stage, _)| stage), LAUNCH_STAGES);
    }

    #[test]
    fn live_inputs_exec_uses_sidecar_binary_and_safe_live_flag() {
        let files = serde_json::json!([{"url":"https://example.invalid/object","path":"n.txt"}]);
        let command = manifest::sidecar_argv(&live_inputs_args(&files));
        assert_eq!(
            command,
            vec![
                crate::SIDECAR_BIN.to_owned(),
                "inputs".into(),
                "--live".into(),
                "--list".into(),
                files.to_string()
            ]
        );
    }

    #[test]
    fn live_inputs_exec_only_old_live_argument_error_is_unsupported() {
        assert!(matches!(
            classify_live_inputs_exec_error(LaunchError::Handle(
                "sidecar exited 1: snapshot request: unknown inputs argument --live".into()
            )),
            LaunchError::InputsUnsupported
        ));
        for error in [
            "sidecar exited 1: delivering inputs: connection refused",
            "sidecar exited 1: delivering inputs: unknown inputs argument --live",
            "sidecar exited 1: address already in use",
            "sidecar exited 1: unknown command",
            "sidecar exited 1: unexpected failure",
        ] {
            assert!(matches!(
                classify_live_inputs_exec_error(LaunchError::Handle(error.into())),
                LaunchError::Handle(_)
            ));
        }
    }

    fn input_response(status: u16, body: &str) -> reqwest::Response {
        http::Response::builder()
            .status(status)
            .body(body.to_owned())
            .unwrap()
            .into()
    }

    #[tokio::test]
    async fn live_inputs_response_requires_every_file_success() {
        let files = serde_json::json!([
            {"url": "https://example.invalid/one", "path": "one.txt"},
            {"url": "https://example.invalid/two", "path": "two.txt"}
        ]);
        check_inputs_response(
            input_response(
                200,
                r#"{"files":[{"path":"one.txt","bytes":4},{"path":"two.txt","bytes":0}]}"#,
            ),
            &files,
        )
        .await
        .unwrap();
        let error = check_inputs_response(input_response(200,
            r#"{"files":[{"path":"one.txt","bytes":4},{"path":"two.txt","bytes":0,"error":"download failed"}]}"#
        ), &files).await.unwrap_err();
        assert!(matches!(error, LaunchError::Inputs(_)));
        assert!(error.to_string().contains("two.txt"));
        for body in [
            r#"{"files":[{"path":"one.txt","bytes":4}]}"#,
            r#"{"files":[{"path":"wrong.txt","bytes":4},{"path":"two.txt","bytes":0}]}"#,
            r#"{"files":[{"path":"one.txt"},{"path":"two.txt","bytes":0}]}"#,
            "not json",
        ] {
            assert!(matches!(
                check_inputs_response(input_response(200, body), &files).await,
                Err(LaunchError::Inputs(_))
            ));
        }
    }

    #[tokio::test]
    async fn live_inputs_response_only_unsupported_statuses_allow_fallback() {
        for status in [404, 405, 501] {
            assert!(matches!(
                check_inputs_response(input_response(status, ""), &serde_json::json!([])).await,
                Err(LaunchError::InputsUnsupported)
            ));
        }
        for status in [400, 401, 403, 408, 429, 500, 503] {
            assert!(matches!(
                check_inputs_response(input_response(status, ""), &serde_json::json!([])).await,
                Err(LaunchError::Inputs(_))
            ));
        }
        // A pre-deploy sidecar rejecting the object envelope with 400 "expected input list"
        // maps to InputsUnsupported so the engine restarts the pod cleanly.
        assert!(matches!(
            check_inputs_response(
                input_response(400, r#"{"error":"expected input list of {url,path}"}"#),
                &serde_json::json!({"files": [], "pruneSlots": ["asgn-1/design"], "verifiedSlots": []}),
            )
            .await,
            Err(LaunchError::InputsUnsupported)
        ));
    }

    /// A pod in `phase` whose agent container is in `state`.
    fn pod_in(phase: &str, state: ContainerState) -> Pod {
        Pod {
            status: Some(PodStatus {
                phase: Some(phase.to_owned()),
                container_statuses: Some(vec![ContainerStatus {
                    name: AGENT_CONTAINER.to_owned(),
                    image: "agent".to_owned(),
                    image_id: String::new(),
                    ready: true,
                    restart_count: 0,
                    state: Some(state),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn exited(exit_code: i32) -> ContainerState {
        ContainerState {
            terminated: Some(ContainerStateTerminated {
                exit_code,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn a_clean_agent_exit_is_gone_while_its_sidecar_still_runs() {
        // The pod stays Running: only the agent container has exited, which
        // `pod_failed` alone never counted as gone.
        let pod = pod_in("Running", exited(0));
        assert!(agent_exited(&pod));
        assert!(!pod_failed(&pod));
    }

    #[test]
    fn a_running_agent_is_not_gone() {
        let running = ContainerState {
            running: Some(Default::default()),
            ..Default::default()
        };
        assert!(!agent_exited(&pod_in("Running", running)));
    }
}

#[cfg(test)]
mod restore_tests {
    use super::*;

    #[test]
    fn never_restart_restore_current_exit_is_classified_before_generic_pod_failure() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {},
            "spec": {"restartPolicy": "Never", "containers": []},
            "status": {"phase": "Failed", "initContainerStatuses": [{
                "name": "restore-journal", "image": "sidecar", "imageID": "", "ready": false,
                "restartCount": 0,
                "state": {"terminated": {"exitCode": 1, "reason": "Error",
                    "message": "state/base-3.tar.zst: invalid tar header"}}
            }]}
        }))
        .unwrap();
        assert!(pod_failed(&pod));
        assert!(matches!(
            restore_failure(&pod),
            Some(LaunchError::Restore { exit_code: 1, .. })
        ));
    }

    #[test]
    fn detects_restore_crash_loop_from_previous_exit_without_waiting_for_pod_failure() {
        for name in ["restore-journal", "restore-workspace"] {
            let pod: Pod = serde_json::from_value(serde_json::json!({
                "metadata": {},
                "status": {"phase": "Pending", "initContainerStatuses": [{
                    "name": name, "image": "sidecar", "imageID": "", "ready": false,
                    "restartCount": 7,
                    "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                    "lastState": {"terminated": {"exitCode": 1, "reason": "Error",
                        "message": "state/base-3.tar.zst: invalid tar header"}}
                }]}
            }))
            .unwrap();
            assert!(
                matches!(restore_failure(&pod), Some(LaunchError::Restore { container, exit_code: 1, .. }) if container == name)
            );
        }
    }

    #[test]
    fn unrelated_init_failure_is_not_a_workspace_restore_error() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {},
            "status": {"initContainerStatuses": [{
                "name": "fetch-inputs", "image": "sidecar", "imageID": "", "ready": false,
                "restartCount": 1, "state": {"terminated": {"exitCode": 1}}
            }]}
        }))
        .unwrap();
        assert!(restore_failure(&pod).is_none());
    }

    #[test]
    fn command_task_manifest_mounts_output_on_agent_sidecar_and_result_reader() {
        use daimyo_types::command_task::CommandTaskSpec;
        use daimyo_types::crd::Resources;
        use daimyo_types::grants::GrantsFile;
        use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
        use daimyo_types::workload::Workload;

        let workload = Workload::Task(TaskId::generate());
        let spec = LaunchSpec {
            runtime: crate::Runtime::Pod,
            target: crate::LaunchTarget {
                workload: workload.clone(),
                org: OrgName::new("seven30").unwrap(),
                project: ProjectName::new("cicada").unwrap(),
                agent: AgentName::new("daimyo-internal-command-runner").unwrap(),
            },
            image: "registry.example/runner@sha256:1111111111111111111111111111111111111111111111111111111111111111".to_owned(),
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            env: Default::default(),
            grants: GrantsFile::new(workload, Vec::new()),
            config_bundle: serde_json::json!({}),
            deadline: Utc::now() + chrono::Duration::minutes(5),
            sidecar_image: "registry.example/sidecar:v2".to_owned(),
            namespace: "seven30-tasks".to_owned(),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
            readonly_input_slots: Vec::new(),
            mounts: Vec::new(),
            workspace: WorkspaceVolume::EmptyDir,
            cache_affinity: None,
        };
        let cmd = CommandTaskSpec {
            class: "fixed-runner".to_owned(),
            image: spec.image.clone(),
            command: vec!["/bin/check".to_owned(), "--json".to_owned()],
            result_path: "report.json".to_owned(),
            input: serde_json::json!({"rev": "abc"}),
            resources: spec.resources.clone(),
            env: Default::default(),
            effective_deadline_secs: 300,
            grants: Vec::new(),
            principal_groups: Vec::new(),
        };
        let objects = manifest::command_task_objects(&spec, &cmd, &KataConfig::default());
        assert_eq!(
            objects
                .config_map
                .data
                .as_ref()
                .and_then(|d| d.get("input.json"))
                .map(String::as_str),
            Some(r#"{"rev":"abc"}"#)
        );
        let pod_spec = objects.pod.spec.expect("pod spec");
        assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));

        // Native sidecar lives in init_containers and mounts command-output read-only.
        let sidecar = pod_spec
            .init_containers
            .as_ref()
            .and_then(|c| c.iter().find(|c| c.name == SIDECAR_CONTAINER))
            .expect("native sidecar in init_containers");
        assert!(
            sidecar
                .volume_mounts
                .as_ref()
                .unwrap()
                .iter()
                .any(|m| m.mount_path == "/workspace/output" && m.read_only == Some(true))
        );

        // Agent container runs cmd.command and mounts /workspace/output rw + /workspace/input.json ro.
        let agent = pod_spec
            .containers
            .iter()
            .find(|c| c.name == AGENT_CONTAINER)
            .expect("agent container");
        assert_eq!(agent.command.as_ref(), Some(&cmd.command));
        assert!(agent.readiness_probe.is_none());
        let agent_mounts = agent.volume_mounts.as_ref().unwrap();
        assert!(
            agent_mounts
                .iter()
                .any(|m| m.mount_path == "/workspace/output" && m.read_only == Some(false))
        );
        assert!(
            agent_mounts
                .iter()
                .any(|m| m.mount_path == "/workspace/input.json" && m.read_only == Some(true))
        );

        // result-reader container holds /workspace/output read-only with zero secrets.
        let reader = pod_spec
            .containers
            .iter()
            .find(|c| c.name == RESULT_READER_CONTAINER)
            .expect("result-reader container");
        assert_eq!(
            reader.command.as_ref(),
            Some(&vec!["/daimyo-sidecar".to_owned(), "hold".to_owned()])
        );
        let reader_mounts = reader.volume_mounts.as_ref().unwrap();
        assert_eq!(reader_mounts.len(), 1);
        assert_eq!(reader_mounts[0].mount_path, "/workspace/output");
        assert_eq!(reader_mounts[0].read_only, Some(true));
    }

    #[test]
    fn parse_captured_result_verifies_digest_size_json_utf8_and_missing() {
        let missing = parse_captured_result(br#"{"status":"missing"}"#).expect("missing ok");
        assert_eq!(missing.digest, None);
        assert_eq!(missing.bytes, None);
        assert_eq!(missing.value, None);

        let body = br#"{"assertion":"passed"}"#;
        let digest = hex::encode(Sha256::digest(body));
        let payload = serde_json::json!({
            "status": "ok",
            "bytes": body.len(),
            "sha256": digest,
            "hex": hex::encode(body),
        });
        let ok = parse_captured_result(payload.to_string().as_bytes()).expect("json ok");
        assert_eq!(ok.digest.as_deref(), Some(digest.as_str()));
        assert_eq!(ok.bytes, Some(body.len() as u64));
        assert_eq!(ok.value, Some(serde_json::json!({"assertion": "passed"})));

        // Plain UTF-8 text falls back to Value::String.
        let text = b"plain output\n";
        let text_digest = hex::encode(Sha256::digest(text));
        let text_payload = serde_json::json!({
            "status": "ok",
            "bytes": text.len(),
            "sha256": text_digest,
            "hex": hex::encode(text),
        });
        let ok_text = parse_captured_result(text_payload.to_string().as_bytes()).expect("utf8 ok");
        assert_eq!(
            ok_text.value,
            Some(serde_json::Value::String("plain output\n".to_owned()))
        );

        // Digest mismatch is rejected.
        let bad_digest = serde_json::json!({
            "status": "ok",
            "bytes": body.len(),
            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
            "hex": hex::encode(body),
        });
        assert!(parse_captured_result(bad_digest.to_string().as_bytes()).is_err());

        // > 64 KiB payload is rejected.
        let oversize = vec![b'x'; daimyo_types::command_task::COMMAND_RESULT_MAX_BYTES + 1];
        let oversize_payload = serde_json::json!({
            "status": "ok",
            "bytes": oversize.len(),
            "sha256": hex::encode(Sha256::digest(&oversize)),
            "hex": hex::encode(&oversize),
        });
        assert!(parse_captured_result(oversize_payload.to_string().as_bytes()).is_err());
    }

    #[tokio::test]
    async fn wait_for_agent_exit_retries_transient_errors_and_fails_fast_on_vanished() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 3 transient errors followed by running, then exit code 42 -> succeeds!
        let attempts = AtomicUsize::new(0);
        let code = wait_for_agent_exit(
            || {
                let n = attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    match n {
                        0..=2 => Err(WaitPollError::Transient(LaunchError::Handle(
                            "transient 500".to_owned(),
                        ))),
                        3 => Ok(None),
                        _ => Ok(Some(42)),
                    }
                }
            },
            Duration::from_millis(1),
            5,
        )
        .await
        .expect("transient errors should retry and succeed");
        assert_eq!(code, 42);
        assert_eq!(attempts.load(Ordering::SeqCst), 5);

        // 404/Vanished fails immediately on first attempt without retrying.
        let vanished_attempts = AtomicUsize::new(0);
        let err = wait_for_agent_exit(
            || {
                vanished_attempts.fetch_add(1, Ordering::SeqCst);
                async move { Err(WaitPollError::Vanished("pod gone".to_owned())) }
            },
            Duration::from_millis(1),
            5,
        )
        .await
        .expect_err("vanished pod must fail immediately");
        assert!(matches!(err, LaunchError::PodVanished(_)));
        assert_eq!(vanished_attempts.load(Ordering::SeqCst), 1);

        // Exceeding max consecutive transient errors fails cleanly.
        let exhaust_attempts = AtomicUsize::new(0);
        let err = wait_for_agent_exit(
            || {
                exhaust_attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    Err(WaitPollError::Transient(LaunchError::Handle(
                        "apiserver down".to_owned(),
                    )))
                }
            },
            Duration::from_millis(1),
            3,
        )
        .await
        .expect_err("exhausted retries must fail");
        assert!(matches!(err, LaunchError::Handle(_)));
        assert_eq!(exhaust_attempts.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn install_grants_args_and_legacy_fallback_detection() {
        let hex = "a".repeat(64);
        assert_eq!(
            install_grants_args(&hex, true),
            vec!["install-grants", "--expected-sha256", &hex, "--wait-drain"]
        );
        assert_eq!(
            install_grants_args(&hex, false),
            vec!["install-grants", "--expected-sha256", &hex]
        );
        assert!(is_legacy_install_grants_arg_error(&LaunchError::Handle(
            "sidecar exited 1: install-grants: usage: install-grants --expected-sha256 <sha256 hex>; the grants file is read from stdin".to_owned()
        )));
        assert!(is_legacy_install_grants_arg_error(&LaunchError::Handle(
            "sidecar exited 1: unexpected argument --wait-drain".to_owned()
        )));
        assert!(!is_legacy_install_grants_arg_error(&LaunchError::Handle(
            "sidecar exited 1: expected sha256 mismatch".to_owned()
        )));
    }

    /// Minimal RFC 3174 SHA-1 for computing WebSocket `Sec-WebSocket-Accept` in
    /// the local mock K8s apiserver test below (no extra dev-dependency needed).
    fn test_sha1(data: &[u8]) -> [u8; 20] {
        let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
        let bit_len = (data.len() as u64) * 8;
        let mut msg = data.to_vec();
        msg.push(0x80);
        while (msg.len() % 64) != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&bit_len.to_be_bytes());
        for chunk in msg.chunks_exact(64) {
            let mut w = [0u32; 80];
            for i in 0..16 {
                w[i] = u32::from_be_bytes([
                    chunk[4 * i],
                    chunk[4 * i + 1],
                    chunk[4 * i + 2],
                    chunk[4 * i + 3],
                ]);
            }
            for i in 16..80 {
                w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
            }
            let [mut a, mut b, mut c, mut d, mut e] = h;
            for (i, &wi) in w.iter().enumerate() {
                let (f, k) = match i {
                    0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                    20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                    40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                    _ => (b ^ c ^ d, 0xCA62C1D6),
                };
                let temp = a
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(wi);
                e = d;
                d = c;
                c = b.rotate_left(30);
                b = a;
                a = temp;
            }
            h[0] = h[0].wrapping_add(a);
            h[1] = h[1].wrapping_add(b);
            h[2] = h[2].wrapping_add(c);
            h[3] = h[3].wrapping_add(d);
            h[4] = h[4].wrapping_add(e);
        }
        let mut out = [0u8; 20];
        for (i, word) in h.iter().enumerate() {
            out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn test_base64(input: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in input.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
            let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
            let n = (b0 << 16) | (b1 << 8) | b2;
            out.push(TABLE[((n >> 18) & 63) as usize] as char);
            out.push(TABLE[((n >> 12) & 63) as usize] as char);
            out.push(if chunk.len() > 1 {
                TABLE[((n >> 6) & 63) as usize] as char
            } else {
                '='
            });
            out.push(if chunk.len() > 2 {
                TABLE[(n & 63) as usize] as char
            } else {
                '='
            });
        }
        out
    }

    fn ws_binary_frame(payload: &[u8]) -> Vec<u8> {
        let mut frame = Vec::with_capacity(payload.len() + 10);
        frame.push(0x82); // FIN + Binary
        if payload.len() < 126 {
            frame.push(payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            frame.push(126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        frame.extend_from_slice(payload);
        frame
    }

    /// R2 §2.4 + §3: Exercises `KataPodBackend::wait_command` end-to-end against
    /// a local mock Kubernetes API server (`GET pod`, transient 500 on first
    /// `exec`, then `v4.channel.k8s.io` WebSocket `read-result` stdout + status,
    /// then `GET log`). Catches BOTH missing `read-result` retries AND any
    /// mutation that drops `result: Some(...)` in `KataPodBackend::wait_command`!
    #[tokio::test]
    async fn kata_wait_command_retries_read_result_and_returns_captured_result() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let result_body = br#"{"assertion":"passed","score":99}"#;
        let result_digest = hex::encode(Sha256::digest(result_body));
        let read_result_json = serde_json::json!({
            "status": "ok",
            "bytes": result_body.len(),
            "sha256": result_digest,
            "hex": hex::encode(result_body),
        })
        .to_string();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let exec_attempts = Arc::new(AtomicUsize::new(0));
        let exec_attempts_srv = Arc::clone(&exec_attempts);
        let payload_srv = read_result_json.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let exec_attempts = Arc::clone(&exec_attempts_srv);
                let payload = payload_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("");
                    if path.contains("/exec?") {
                        let attempt = exec_attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            // Inject a transient K8s API 500 on the first read-result exec.
                            let body = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"apiserver hiccup","code":500}"#;
                            let resp = format!(
                                "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                            return;
                        }
                        let ws_key = req
                            .lines()
                            .find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                k.eq_ignore_ascii_case("sec-websocket-key")
                                    .then(|| v.trim().to_owned())
                            })
                            .unwrap_or_default();
                        let accept = test_base64(&test_sha1(
                            format!("{ws_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
                        ));
                        let handshake = format!(
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
                        );
                        let _ = sock.write_all(handshake.as_bytes()).await;

                        // Channel 1 = stdout with read-result JSON payload.
                        let mut stdout_msg = Vec::with_capacity(1 + payload.len());
                        stdout_msg.push(1u8);
                        stdout_msg.extend_from_slice(payload.as_bytes());
                        let _ = sock.write_all(&ws_binary_frame(&stdout_msg)).await;

                        // Channel 3 = K8s Status Success (exit code 0).
                        let status_json = br#"{"metadata":{},"status":"Success"}"#;
                        let mut status_msg = Vec::with_capacity(1 + status_json.len());
                        status_msg.push(3u8);
                        status_msg.extend_from_slice(status_json);
                        let _ = sock.write_all(&ws_binary_frame(&status_msg)).await;

                        // WebSocket Close frame.
                        let _ = sock.write_all(&[0x88, 0x00]).await;
                        let _ = sock.flush().await;
                    } else if path.contains("/log?") || path.ends_with("/log") {
                        let body = "command diag\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else {
                        // Pod GET returning terminated agent with exitCode = 0.
                        let pod_json = serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "metadata": {"name": "cmd-pod-1", "namespace": "daimyo-tasks-org"},
                            "status": {
                                "phase": "Running",
                                "containerStatuses": [{
                                    "name": AGENT_CONTAINER,
                                    "image": "registry.example/cmd@sha256:1111111111111111111111111111111111111111111111111111111111111111",
                                    "imageID": "",
                                    "ready": false,
                                    "restartCount": 0,
                                    "state": {"terminated": {"exitCode": 0}}
                                }]
                            }
                        })
                        .to_string();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            pod_json.len(),
                            pod_json
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let client =
            kube::Client::try_from(kube::Config::new(format!("http://{addr}").parse().unwrap()))
                .unwrap();
        let backend = KataPodBackend::new(client, KataConfig::default());
        let handle = Handle(serde_json::json!({
            "namespace": "daimyo-tasks-org",
            "pod": "cmd-pod-1",
            "secret": "cmd-pod-1-grants",
            "config_map": "cmd-pod-1-config",
            "agent_port": 8080,
            "deadline": (Utc::now() + chrono::Duration::minutes(5)).to_rfc3339(),
        }));
        let cmd = daimyo_types::command_task::CommandTaskSpec {
            class: "fixed-runner".to_owned(),
            image: "registry.example/cmd@sha256:1111111111111111111111111111111111111111111111111111111111111111".to_owned(),
            command: vec!["/bin/true".to_owned()],
            result_path: "result.json".to_owned(),
            input: serde_json::json!({}),
            resources: daimyo_types::crd::Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            env: Default::default(),
            effective_deadline_secs: 60,
            grants: Vec::new(),
            principal_groups: Vec::new(),
        };

        let outcome = backend
            .wait_command(&handle, &cmd)
            .await
            .expect("wait_command must retry transient 500 on read-result and succeed");
        server.abort();

        assert_eq!(exec_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(outcome.exit_code, 0);
        assert_eq!(
            outcome.result,
            Some(serde_json::json!({"assertion": "passed", "score": 99}))
        );
        assert_eq!(
            outcome.result_digest.as_deref(),
            Some(result_digest.as_str())
        );
        assert_eq!(outcome.result_bytes, Some(result_body.len() as u64));
        assert_eq!(outcome.stderr.as_deref(), Some("command diag\n"));
    }

    /// R3 New 2: a hanging `capabilities` probe (e.g., an `origin/main` sidecar
    /// whose unknown subcommand falls through to `serve` while S3 is unreachable)
    /// MUST time out cleanly and return `Ok(false)` (legacy) instead of hanging.
    #[tokio::test]
    async fn kata_capability_probe_times_out_as_legacy() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept connections and intentionally never respond.
        let server = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let client =
            kube::Client::try_from(kube::Config::new(format!("http://{addr}").parse().unwrap()))
                .unwrap();
        let backend = KataPodBackend::new(client, KataConfig::default());
        let handle = Handle(serde_json::json!({
            "namespace": "daimyo-tasks-org",
            "pod": "legacy-pod-1",
            "secret": "legacy-pod-1-grants",
            "config_map": "legacy-pod-1-config",
            "agent_port": 8080,
            "deadline": (Utc::now() + chrono::Duration::minutes(5)).to_rfc3339(),
        }));

        let started = std::time::Instant::now();
        let supported = backend
            .probe_scoped_git_with_timeout(&handle, Duration::from_millis(150))
            .await
            .expect("hanging probe must degrade to Ok(false), not error");
        server.abort();

        assert!(!supported, "timed-out probe must be treated as legacy");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "probe must return promptly on timeout, elapsed {:?}",
            started.elapsed()
        );
    }

    /// R3 New 1: when `replace_grants` revokes a pre-deploy (legacy) sidecar via
    /// the two-argument `install-grants` path, it MUST install the revoked file,
    /// patch the Secret, AND return `Err(LaunchError::LegacyRevocationNotDrained)`
    /// rather than `Ok(())` so callers never falsely claim `drained`.
    #[tokio::test]
    async fn kata_replace_grants_legacy_fallback_returns_not_drained() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let workload =
            daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap());
        let initial_grants = serde_json::to_vec(&GrantsFile::new(workload.clone(), Vec::new()))
            .expect("serialize grants");
        let patched_secret = Arc::new(AtomicBool::new(false));
        let patched_srv = Arc::clone(&patched_secret);
        let saw_two_arg_install = Arc::new(AtomicBool::new(false));
        let two_arg_srv = Arc::clone(&saw_two_arg_install);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let initial = initial_grants.clone();
                let patched = Arc::clone(&patched_srv);
                let two_arg = Arc::clone(&two_arg_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let method = first_line.split_whitespace().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("");

                    if method == "PATCH" && path.contains("/secrets/") {
                        patched.store(true, Ordering::SeqCst);
                        let body = r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"legacy-pod-1-grants","namespace":"daimyo-tasks-org"}}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        return;
                    }
                    if path.contains("/exec?") {
                        let ws_key = req
                            .lines()
                            .find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                k.eq_ignore_ascii_case("sec-websocket-key")
                                    .then(|| v.trim().to_owned())
                            })
                            .unwrap_or_default();
                        let accept = test_base64(&test_sha1(
                            format!("{ws_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
                        ));
                        let handshake = format!(
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
                        );
                        let _ = sock.write_all(handshake.as_bytes()).await;

                        if path.contains("read-grants") {
                            let mut stdout_msg = Vec::with_capacity(1 + initial.len());
                            stdout_msg.push(1u8);
                            stdout_msg.extend_from_slice(&initial);
                            let _ = sock.write_all(&ws_binary_frame(&stdout_msg)).await;
                            let status = br#"{"metadata":{},"status":"Success"}"#;
                            let mut status_msg = Vec::with_capacity(1 + status.len());
                            status_msg.push(3u8);
                            status_msg.extend_from_slice(status);
                            let _ = sock.write_all(&ws_binary_frame(&status_msg)).await;
                        } else if path.contains("capabilities") {
                            // Legacy sidecar fails capabilities check with non-zero exit.
                            let status = br#"{"metadata":{},"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"1"}]}}"#;
                            let mut status_msg = Vec::with_capacity(1 + status.len());
                            status_msg.push(3u8);
                            status_msg.extend_from_slice(status);
                            let _ = sock.write_all(&ws_binary_frame(&status_msg)).await;
                        } else if path.contains("install-grants") {
                            // Must NOT pass `--wait-drain` on the legacy path!
                            assert!(
                                !path.contains("--wait-drain"),
                                "legacy sidecar must receive 2-arg install-grants without --wait-drain: {path}"
                            );
                            two_arg.store(true, Ordering::SeqCst);
                            let status = br#"{"metadata":{},"status":"Success"}"#;
                            let mut status_msg = Vec::with_capacity(1 + status.len());
                            status_msg.push(3u8);
                            status_msg.extend_from_slice(status);
                            let _ = sock.write_all(&ws_binary_frame(&status_msg)).await;
                        }
                        let _ = sock.write_all(&[0x88, 0x00]).await;
                        let _ = sock.flush().await;
                    }
                });
            }
        });

        let client =
            kube::Client::try_from(kube::Config::new(format!("http://{addr}").parse().unwrap()))
                .unwrap();
        let backend = KataPodBackend::new(client, KataConfig::default());
        let handle = Handle(serde_json::json!({
            "namespace": "daimyo-tasks-org",
            "pod": "legacy-pod-1",
            "secret": "legacy-pod-1-grants",
            "config_map": "legacy-pod-1-config",
            "agent_port": 8080,
            "deadline": (Utc::now() + chrono::Duration::minutes(5)).to_rfc3339(),
        }));
        let revoked = GrantsFile::revoked(workload);
        let err = backend
            .replace_grants(&handle, &revoked)
            .await
            .expect_err("legacy 2-arg fallback must return LegacyRevocationNotDrained");
        server.abort();

        assert!(
            matches!(err, LaunchError::LegacyRevocationNotDrained),
            "expected LegacyRevocationNotDrained, got {err:?}"
        );
        assert!(saw_two_arg_install.load(Ordering::SeqCst));
        assert!(patched_secret.load(Ordering::SeqCst));
    }
}
