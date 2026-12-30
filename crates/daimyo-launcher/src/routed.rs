//! Dispatches launches between the pod backend and the molecule runner pool
//! (SPEC-0003 §4.1, D-M5).
//!
//! `start` routes by [`LaunchSpec::runtime`]; every handle-taking method
//! routes by the handle's `runtime` field. `discard_unrecorded` goes to both
//! backends, since an interrupted start of either kind may have left
//! something behind; `prepare_grants`, `task_objects` and
//! `delete_task_object` go to the pod backend only — molecule agents hold no
//! Kubernetes grants, and the pool has no labelled cluster objects.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_types::git_route::RunnerGitSupport;
use daimyo_types::grants::{GrantsFile, SecretBinding};
use daimyo_types::workload::Workload;
use serde_json::Value;
use url::Url;

use crate::backend::{Backend, FoundObject, Handle, TaskObject};
use crate::error::LaunchError;
use crate::molecule::{MOLECULE_RUNTIME, MoleculeBackend};
use crate::spec::{LaunchSpec, LaunchTarget, Runtime};

/// The detail every no-pool refusal names (contract: absent `[molecule]`).
const NO_POOL: &str = "this server has no molecule runner pool configured";

/// Routes launches to the pod backend or the molecule runner pool.
pub struct RoutedBackend {
    /// The configured pod backend (kata, or fake in dev).
    pod: Arc<dyn Backend>,
    /// The runner-pool backend when the config names a pool.
    molecule: Option<MoleculeBackend>,
}

impl RoutedBackend {
    /// Wraps the pod backend; `molecule` is `Some` when a pool is configured.
    pub fn new(pod: Arc<dyn Backend>, molecule: Option<MoleculeBackend>) -> Self {
        Self { pod, molecule }
    }

    /// The backend `handle` belongs to; `None` for a molecule handle when
    /// this server has no runner pool configured.
    fn routed(&self, handle: &Handle) -> Option<&dyn Backend> {
        if is_molecule(handle) {
            self.molecule
                .as_ref()
                .map(|molecule| molecule as &dyn Backend)
        } else {
            Some(self.pod.as_ref())
        }
    }
}

/// Whether the handle names a molecule run.
fn is_molecule(handle: &Handle) -> bool {
    handle.0.get("runtime").and_then(Value::as_str) == Some(MOLECULE_RUNTIME)
}

/// The error a molecule handle gets when this server has no pool.
fn no_pool() -> LaunchError {
    LaunchError::Molecule(NO_POOL.to_owned())
}

#[async_trait]
impl Backend for RoutedBackend {
    async fn prepare_grants(&self, target: &LaunchTarget) -> Result<SecretBinding, LaunchError> {
        self.pod.prepare_grants(target).await
    }

    async fn grant_binding(&self, handle: &Handle) -> Result<SecretBinding, LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .grant_binding(handle)
            .await
    }

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        match spec.runtime {
            Runtime::Pod => self.pod.start(spec).await,
            Runtime::Molecule => match &self.molecule {
                Some(molecule) => molecule.start(spec).await,
                None => Err(LaunchError::Start {
                    task: spec.target.workload.to_string(),
                    timeout: Duration::ZERO,
                    detail: NO_POOL.to_owned(),
                }),
            },
        }
    }

    async fn start_command(
        &self,
        spec: &LaunchSpec,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<Handle, LaunchError> {
        self.pod.start_command(spec, cmd).await
    }

    async fn wait_command(
        &self,
        handle: &Handle,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<daimyo_types::command_task::CommandTaskOutcome, LaunchError> {
        self.pod.wait_command(handle, cmd).await
    }

    async fn discard_unrecorded(
        &self,
        namespace: &str,
        workload: &Workload,
    ) -> Result<(), LaunchError> {
        let pod_result = self.pod.discard_unrecorded(namespace, workload).await;
        let molecule_result = match &self.molecule {
            Some(molecule) => molecule.discard_unrecorded(namespace, workload).await,
            None => Ok(()),
        };
        pod_result.and(molecule_result)
    }

    async fn discard_unrecorded_for(
        &self,
        runtime: Runtime,
        namespace: &str,
        workload: &Workload,
    ) -> Result<(), LaunchError> {
        match runtime {
            Runtime::Pod => self.pod.discard_unrecorded(namespace, workload).await,
            Runtime::Molecule => match &self.molecule {
                Some(molecule) => molecule.discard_unrecorded(namespace, workload).await,
                None => Ok(()),
            },
        }
    }

    async fn find_unrecorded(
        &self,
        runtime: Runtime,
        namespace: &str,
        workload: &Workload,
    ) -> Result<Vec<FoundObject>, LaunchError> {
        match runtime {
            Runtime::Pod => self.pod.find_unrecorded(runtime, namespace, workload).await,
            Runtime::Molecule => Ok(Vec::new()),
        }
    }

    async fn discard_found(
        &self,
        runtime: Runtime,
        namespace: &str,
        workload: &Workload,
        found: &[FoundObject],
    ) -> Result<(), LaunchError> {
        match runtime {
            Runtime::Pod => {
                self.pod
                    .discard_found(runtime, namespace, workload, found)
                    .await
            }
            Runtime::Molecule => {
                self.discard_unrecorded_for(runtime, namespace, workload)
                    .await
            }
        }
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .read_grants(handle)
            .await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .locate(handle)
            .await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .finish(handle)
            .await
    }

    async fn fetch_inputs(&self, handle: &Handle, files: &Value) -> Result<(), LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .fetch_inputs(handle, files)
            .await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .exec_in_sidecar(handle, args, timeout)
            .await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .replace_grants(handle, grants)
            .await
    }

    async fn sidecar_supports_scoped_git(&self, handle: &Handle) -> Result<bool, LaunchError> {
        self.routed(handle)
            .ok_or_else(no_pool)?
            .sidecar_supports_scoped_git(handle)
            .await
    }

    async fn molecule_git_support(&self) -> RunnerGitSupport {
        match &self.molecule {
            Some(molecule) => molecule.molecule_git_support().await,
            None => RunnerGitSupport::default(),
        }
    }

    async fn task_objects(&self, namespace: &str) -> Result<Vec<TaskObject>, LaunchError> {
        self.pod.task_objects(namespace).await
    }

    async fn delete_task_object(
        &self,
        namespace: &str,
        object: &TaskObject,
    ) -> Result<(), LaunchError> {
        self.pod.delete_task_object(namespace, object).await
    }

    fn supports_workspace_pvc(&self) -> bool {
        self.pod.supports_workspace_pvc()
    }

    async fn ensure_workspace_pvc(
        &self,
        namespace: &str,
        target: &LaunchTarget,
        pvc: &str,
        storage_class: &str,
        size: &str,
        from_snapshot: Option<&str>,
    ) -> Result<(), LaunchError> {
        self.pod
            .ensure_workspace_pvc(namespace, target, pvc, storage_class, size, from_snapshot)
            .await
    }

    async fn snapshot_workspace_pvc(
        &self,
        namespace: &str,
        target: &LaunchTarget,
        pvc: &str,
        snapshot_name: &str,
        snapshot_class: &str,
        wait_ready: bool,
    ) -> Result<(), LaunchError> {
        self.pod
            .snapshot_workspace_pvc(
                namespace,
                target,
                pvc,
                snapshot_name,
                snapshot_class,
                wait_ready,
            )
            .await
    }

    async fn delete_workspace_pvc(&self, namespace: &str, pvc: &str) -> Result<(), LaunchError> {
        self.pod.delete_workspace_pvc(namespace, pvc).await
    }

    async fn delete_workspace_snapshot(
        &self,
        namespace: &str,
        snapshot_name: &str,
    ) -> Result<(), LaunchError> {
        self.pod
            .delete_workspace_snapshot(namespace, snapshot_name)
            .await
    }
}

#[cfg(test)]
mod tests {
    //! Routing between the fake pod backend and a fake runner pool.

    use serde_json::json;

    use super::*;
    use crate::FakeBackend;
    use crate::molecule::tests::{FakeRunner, TASK, TOKEN, spec};

    /// A routed backend over a fake pod backend and a live fake runner.
    async fn routed() -> (
        RoutedBackend,
        Arc<FakeBackend>,
        FakeRunner,
        std::net::SocketAddr,
    ) {
        let (runner, addr) = FakeRunner::spawn().await;
        let pod = Arc::new(FakeBackend::new());
        let molecule = MoleculeBackend::new(crate::MoleculeRunners::new(
            "127.0.0.1".to_owned(),
            addr.port(),
            TOKEN.to_owned(),
        ));
        (
            RoutedBackend::new(pod.clone(), Some(molecule)),
            pod,
            runner,
            addr,
        )
    }

    #[tokio::test]
    async fn start_routes_by_runtime_and_handle_methods_by_handle_runtime() {
        let (routed, pod, runner, addr) = routed().await;

        // A pod spec goes to the pod backend; the pool sees nothing.
        let (pod_handle, pod_url) = routed.start(&spec(Runtime::Pod)).await.unwrap();
        assert!(pod_handle.0.get("runtime").is_none());
        assert!(runner.starts().is_empty());
        // A molecule spec goes to the pool.
        let (mol_handle, mol_url) = routed.start(&spec(Runtime::Molecule)).await.unwrap();
        assert_eq!(mol_handle.0["runtime"], json!(MOLECULE_RUNTIME));
        assert_eq!(runner.starts().len(), 1);

        // locate by handle runtime.
        assert_eq!(routed.locate(&pod_handle).await.unwrap(), Some(pod_url));
        assert_eq!(routed.locate(&mol_handle).await.unwrap(), Some(mol_url));

        // exec by handle runtime.
        let args = vec!["snapshot".to_owned()];
        routed
            .exec_in_sidecar(&mol_handle, &args, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(runner.execs(), vec![args.clone()]);
        routed
            .exec_in_sidecar(&pod_handle, &args, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(runner.execs().len(), 1, "the pod exec stayed off the pool");
        assert_eq!(pod.execs().len(), 1);

        // grants by handle runtime.
        let grants = spec(Runtime::Molecule).grants;
        routed.replace_grants(&mol_handle, &grants).await.unwrap();
        assert_eq!(runner.grants_puts().len(), 1);
        assert_eq!(routed.read_grants(&mol_handle).await.unwrap(), grants);
        assert_eq!(
            routed.read_grants(&pod_handle).await.unwrap(),
            spec(Runtime::Pod).grants
        );

        // inputs by handle runtime: the fake pod backend answers unsupported.
        let files = json!([{"url": "http://minio/x", "path": "inputs/x.txt"}]);
        routed.fetch_inputs(&mol_handle, &files).await.unwrap();
        assert_eq!(runner.inputs(), vec![files.clone()]);
        let error = routed
            .fetch_inputs(&pod_handle, &files)
            .await
            .err()
            .unwrap();
        assert!(matches!(error, LaunchError::InputsUnsupported), "{error}");

        // grant_binding routes too: molecule runs hold no Kubernetes grants.
        let target = spec(Runtime::Molecule).target;
        routed.prepare_grants(&target).await.unwrap();
        assert!(routed.grant_binding(&pod_handle).await.is_ok());
        let error = routed.grant_binding(&mol_handle).await.err().unwrap();
        assert!(matches!(error, LaunchError::Handle(_)), "{error}");

        // finish by handle runtime.
        routed.finish(&mol_handle).await.unwrap();
        assert_eq!(runner.deletes(), vec![TASK.to_owned()]);
        routed.finish(&pod_handle).await.unwrap();
        assert_eq!(routed.locate(&pod_handle).await.unwrap(), None);

        // prepare_grants/task_objects are the pod backend's alone.
        assert!(
            routed
                .task_objects("seven30-tasks")
                .await
                .unwrap()
                .is_empty()
        );
        let _ = addr;
    }

    #[tokio::test]
    async fn discard_unrecorded_goes_to_both_backends() {
        let (routed, pod, runner, _addr) = routed().await;
        let workload = Workload::Task(daimyo_types::ids::TaskId::new(TASK).unwrap());
        // The pod side drops its reserved grants, the pool side deletes.
        let target = spec(Runtime::Pod).target;
        routed.prepare_grants(&target).await.unwrap();
        let pod_backend: Arc<dyn Backend> = pod;
        let probe = Handle(json!({"task": TASK}));
        assert!(pod_backend.grant_binding(&probe).await.is_ok());
        routed
            .discard_unrecorded("seven30-tasks", &workload)
            .await
            .unwrap();
        assert_eq!(runner.deletes(), vec![TASK.to_owned()]);
        assert!(pod_backend.grant_binding(&probe).await.is_err());
    }

    #[tokio::test]
    async fn discard_unrecorded_for_routes_only_to_the_selected_runtime() {
        let (routed, pod, runner, _addr) = routed().await;
        let workload = Workload::Task(daimyo_types::ids::TaskId::new(TASK).unwrap());
        let target = spec(Runtime::Pod).target;
        routed.prepare_grants(&target).await.unwrap();
        let pod_backend: Arc<dyn Backend> = pod;
        let probe = Handle(json!({"task": TASK}));
        assert!(pod_backend.grant_binding(&probe).await.is_ok());

        // Molecule runtime hits ONLY the molecule pool; pod objects remain untouched.
        routed
            .discard_unrecorded_for(Runtime::Molecule, "seven30-tasks", &workload)
            .await
            .unwrap();
        assert_eq!(runner.deletes(), vec![TASK.to_owned()]);
        assert!(
            pod_backend.grant_binding(&probe).await.is_ok(),
            "molecule discard must not touch pod backend"
        );

        // Pod runtime hits ONLY the pod backend; molecule pool sees no extra DELETE.
        routed
            .discard_unrecorded_for(Runtime::Pod, "seven30-tasks", &workload)
            .await
            .unwrap();
        assert_eq!(runner.deletes(), vec![TASK.to_owned()]);
        assert!(
            pod_backend.grant_binding(&probe).await.is_err(),
            "pod discard removes pod objects"
        );
    }

    #[tokio::test]
    async fn a_molecule_launch_without_a_pool_is_refused() {
        let routed = RoutedBackend::new(Arc::new(FakeBackend::new()), None);
        let error = routed
            .start(&spec(Runtime::Molecule))
            .await
            .expect_err("no pool refuses");
        match &error {
            LaunchError::Start {
                task,
                timeout,
                detail,
            } => {
                assert_eq!(task, TASK);
                assert_eq!(*timeout, Duration::ZERO);
                assert_eq!(detail, "this server has no molecule runner pool configured");
            }
            other => panic!("{other}"),
        }

        // Handle methods fail naming the missing pool: configuration alone
        // cannot prove that an existing run disappeared.
        let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let handle = Handle(crate::molecule::tests::handle_json(addr, "b"));
        let error = routed.locate(&handle).await.err().unwrap();
        assert!(
            matches!(&error, LaunchError::Molecule(detail) if detail.contains("no molecule runner pool")),
            "{error}"
        );
        assert!(routed.finish(&handle).await.is_err());
        // Pod handles are untouched by the missing pool.
        let (pod_handle, _) = routed.start(&spec(Runtime::Pod)).await.unwrap();
        assert!(routed.locate(&pod_handle).await.unwrap().is_some());
    }
}
