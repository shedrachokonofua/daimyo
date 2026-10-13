//! Reading a session's live pod workspace through `pods/exec` (§11a).
//!
//! A session pod is a task pod: its name and namespace come from the
//! launcher handle the session row stores, and its `agent` container mounts
//! `/workspace` read-write (the sidecar's mount is read-only and its image
//! has no shell). The exec itself is the sandbox one (§10.1) — same
//! preflight, same path rules — addressed at that pod and container instead
//! of a sandbox's.

use futures::StreamExt;
use k8s_openapi::api::core::v1::Pod;
use kube::Api;

use crate::error::{Result, SandboxError};
use crate::exec::Target;

/// The container that mounts `/workspace` read-write in a task/session pod.
const AGENT_CONTAINER: &str = "agent";

/// The pod a session handle names: `(namespace, pod)`.
fn pod_of(handle: &serde_json::Value) -> Result<(String, String)> {
    let namespace = handle
        .get("namespace")
        .and_then(|value| value.as_str())
        .ok_or_else(|| {
            SandboxError::Exec("the session pod handle names no namespace".to_owned())
        })?;
    let pod = handle
        .get("pod")
        .and_then(|value| value.as_str())
        .ok_or_else(|| SandboxError::Exec("the session pod handle names no pod".to_owned()))?;
    Ok((namespace.to_owned(), pod.to_owned()))
}

/// Reads one file from a session pod's `/workspace` (already normalized).
pub async fn read_file(
    kube: &kube::Client,
    handle: &serde_json::Value,
    session: &str,
    relative: &str,
) -> Result<Vec<u8>> {
    let (namespace, pod) = pod_of(handle)?;
    let pods: Api<Pod> = Api::namespaced(kube.clone(), &namespace);
    let target = Target {
        pods: &pods,
        sandbox: session,
        pod: &pod,
        container: AGENT_CONTAINER,
    };
    let mut stream = crate::exec::read_file(target, relative).await?;
    collect(&mut stream).await
}

/// Writes one file into a session pod's `/workspace` (already normalized).
pub async fn write_file(
    kube: &kube::Client,
    handle: &serde_json::Value,
    session: &str,
    relative: &str,
    contents: crate::exec::BoxStream<std::result::Result<bytes::Bytes, SandboxError>>,
) -> Result<()> {
    let (namespace, pod) = pod_of(handle)?;
    let pods: Api<Pod> = Api::namespaced(kube.clone(), &namespace);
    let target = Target {
        pods: &pods,
        sandbox: session,
        pod: &pod,
        container: AGENT_CONTAINER,
    };
    crate::exec::write_file(target, relative, contents).await
}

/// Tars one directory of a session pod's `/workspace` (already normalized).
pub async fn archive(
    kube: &kube::Client,
    handle: &serde_json::Value,
    session: &str,
    relative: Option<&str>,
) -> Result<Vec<u8>> {
    let (namespace, pod) = pod_of(handle)?;
    let pods: Api<Pod> = Api::namespaced(kube.clone(), &namespace);
    let target = Target {
        pods: &pods,
        sandbox: session,
        pod: &pod,
        container: AGENT_CONTAINER,
    };
    let mut stream = crate::exec::get_archive(target, relative).await?;
    collect(&mut stream).await
}

/// Lists one directory by parsing `find -printf` output from the pod.
///
/// The output is NUL-separated `path\ttype\tsize\tmtime` records, so file
/// names with spaces or newlines survive. Paths come back workspace-relative.
pub async fn list(
    kube: &kube::Client,
    handle: &serde_json::Value,
    session: &str,
    relative: Option<&str>,
    recursive: bool,
) -> Result<Vec<crate::exec::ListingEntry>> {
    let (namespace, pod) = pod_of(handle)?;
    let pods: Api<Pod> = Api::namespaced(kube.clone(), &namespace);
    let target = Target {
        pods: &pods,
        sandbox: session,
        pod: &pod,
        container: AGENT_CONTAINER,
    };
    let mut stream = crate::exec::list(target, relative, recursive).await?;
    let bytes = collect(&mut stream).await?;
    Ok(crate::exec::parse_listing(&bytes))
}

async fn collect(
    stream: &mut crate::exec::BoxStream<std::result::Result<bytes::Bytes, SandboxError>>,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(bytes)
}
