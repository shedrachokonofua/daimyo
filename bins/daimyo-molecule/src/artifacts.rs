//! Native task artifact upload (`mcp__daimyo__upload_artifact`) for Molecule runs.
//!
//! WASM agents have no raw sockets or localhost sidecar proxy, so the runner
//! exposes a built-in tool that reads a file or streams a tar archive of a
//! directory beneath `/work` directly to `PUT /v1/tasks/{id}/artifacts/{name}`
//! using the run's live [`GrantsCell`] `DaimyoApi` token.
//!
//! Security and lifecycle invariants:
//! - Every path is normalized beneath `/work` (also accepting the `/workspace`
//!   alias) and resolved with `cap-primitives` openat semantics so neither `..`
//!   segments nor guest-created symlinks can escape the run's workspace.
//! - Directories are streamed as tar archives with symlinks archived as links,
//!   never dereferenced, with bounded memory and strict size enforcement against
//!   [`daimyo_archive::MAX_ARTIFACT_BYTES`].
//! - Uploads require an active turn task id (`TaskMessage.task.id`), preventing
//!   stale/post-turn uploads and ensuring session runs target the active turn's
//!   task id rather than the session id.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use cap_primitives::fs::{FollowSymlinks, OpenOptions};
use daimyo_archive::{MAX_ARTIFACT_BYTES, validate_name};
use daimyo_types::contract::AgentEvent;
use daimyo_types::ids::TaskId;
use daimyo_types::workload::Workload;
use futures::StreamExt;
use molecule_host::hooks::{
    RemoteCallContext, RemoteExecRequest, RemoteFsError, RemoteWorkspace, ToolOutput, ToolSpec,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;

use crate::files::{
    FileError, append_tree, beneath_error, dot, open_dir, open_root, relative_path,
};
use crate::grants::GrantsCell;

/// Built-in tool name on the virtual `daimyo` server for uploading task artifacts.
pub const UPLOAD_ARTIFACT_TOOL: &str = "mcp__daimyo__upload_artifact";

/// Streaming chunk size for file and directory tar uploads.
const CHUNK_BYTES: usize = 64 * 1024;

/// Bounded channel depth for streaming directory tar archives (8 * 64 KiB = 512 KiB).
const TAR_CHANNEL_CAPACITY: usize = 8;

/// Standard tar EOF trailer size (two 512-byte zero blocks).
const TAR_EOF_BYTES: u64 = 1024;

/// Connect timeout for artifact PUT requests (no total timeout: large uploads stream).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum size buffered in memory when uploading an artifact from a remote
/// swarm sandbox container (matches `daimyo-exec`'s 64 MiB read ceiling).
pub const MAX_REMOTE_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;

/// Timeout for packing a remote directory via `tar` inside a swarm sandbox.
const REMOTE_TAR_TIMEOUT: Duration = Duration::from_secs(120);

/// Metadata for an artifact uploaded during a turn, used to update the A2A
/// task's `artifacts` list and emit `artifact-update` frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedArtifact {
    /// Artifact name (`^[A-Za-z0-9._-]{1,128}$`).
    pub name: String,
    /// Relative Daimyo API URI (`/v1/tasks/{task}/artifacts/{name}`).
    pub uri: String,
    /// Object key in the org bucket, as returned by the API.
    pub key: String,
    /// Stored size in bytes, as returned by the API.
    pub size: u64,
    /// Whether the source path was a directory packed into a `.tar` archive.
    pub archived: bool,
}

#[derive(Deserialize)]
struct UploadArgs {
    path: String,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Deserialize)]
struct ArtifactDoc {
    key: String,
    size: u64,
}

/// Tool spec for `mcp__daimyo__upload_artifact`.
pub fn upload_artifact_spec() -> ToolSpec {
    ToolSpec {
        name: UPLOAD_ARTIFACT_TOOL.to_owned(),
        title: Some("Upload Task Artifact".to_owned()),
        description: concat!(
            "Uploads a file or directory from /work as a task artifact stored in Daimyo's ",
            "object store and recorded on this task (up to 1 GiB). Directories are packed as ",
            "a .tar archive (symlinks are preserved as links, never followed). ",
            "Artifact names must match ^[A-Za-z0-9._-]{1,128}$ and not be '.' or '..'; ",
            "when omitted, the name defaults to the file's basename (or '<dirname>.tar' for a directory)."
        )
        .to_owned(),
        parameters_json: json!({
            "type": "object",
            "required": ["path"],
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Path to a regular file or directory under /work (relative to /work, or prefixed with /work/ or /workspace/)."
                },
                "name": {
                    "type": "string",
                    "description": "Optional artifact name (^[A-Za-z0-9._-]{1,128}$, not '.' or '..'). Defaults to the basename (or '<dirname>.tar' for directories)."
                }
            },
            "additionalProperties": false
        })
        .to_string(),
        output_schema_json: Some(
            json!({
                "type": "object",
                "required": ["name", "uri", "key", "size", "archived"],
                "properties": {
                    "name": { "type": "string" },
                    "uri": { "type": "string" },
                    "key": { "type": "string" },
                    "size": { "type": "integer", "minimum": 0 },
                    "archived": { "type": "boolean" }
                }
            })
            .to_string(),
        ),
        annotations_json: Some(json!({ "idempotentHint": true }).to_string()),
    }
}

/// Normalizes a guest path under `/work` (or its `/workspace` alias) into a
/// workspace-relative path, refusing any absolute path outside `/work` and any
/// `..` traversal.
pub fn normalize_work_path(raw: &str) -> Result<PathBuf, FileError> {
    if raw.is_empty() {
        return Err(FileError::Invalid("path must not be empty".to_owned()));
    }
    let stripped = match raw {
        "/work" | "/workspace" => ".",
        _ => {
            if let Some(rest) = raw
                .strip_prefix("/work/")
                .or_else(|| raw.strip_prefix("/workspace/"))
            {
                let trimmed = rest.trim_start_matches('/');
                if trimmed.is_empty() { "." } else { trimmed }
            } else {
                raw
            }
        }
    };
    relative_path(stripped)
}

/// Validates an artifact name against `daimyo_archive::validate_name`.
fn validate_artifact_name(name: &str) -> Result<(), String> {
    validate_name(name).map_err(|_| {
        format!(
            "invalid artifact name {name:?}: must match ^[A-Za-z0-9._-]{{1,128}}$ and not be '.' or '..'"
        )
    })
}

/// Derives a default artifact name from the workspace-relative path and target
/// kind when the caller omitted `name`.
fn derive_artifact_name(rel: &Path, is_dir: bool) -> Result<String, String> {
    let candidate = match rel.file_name().and_then(|part| part.to_str()) {
        Some(base) if !base.is_empty() => {
            if is_dir && !base.ends_with(".tar") {
                format!("{base}.tar")
            } else {
                base.to_owned()
            }
        }
        None if is_dir => "workspace.tar".to_owned(),
        _ => {
            return Err(
                "could not derive a valid UTF-8 artifact name from path; pass 'name' explicitly"
                    .to_owned(),
            );
        }
    };
    validate_artifact_name(&candidate)?;
    Ok(candidate)
}

enum UploadTarget {
    File { file: std::fs::File },
    Dir { dir: std::fs::File },
    RemoteBytes { bytes: Vec<u8>, archived: bool },
}

async fn try_open_remote_target(
    remote: &dyn RemoteWorkspace,
    rel: &Path,
    shown: &str,
    max_bytes: u64,
    cancel: CancellationToken,
) -> Result<Option<UploadTarget>, String> {
    let remote_cap = max_bytes.min(MAX_REMOTE_ARTIFACT_BYTES);
    let rel_str = rel.to_string_lossy();
    let remote_rel = if rel_str == "." {
        String::new()
    } else {
        rel_str.into_owned()
    };
    let ctx = RemoteCallContext {
        tool_call_id: "upload_artifact".to_owned(),
        agent_path: "root".to_owned(),
        job: None,
    };
    let read_res = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("artifact upload canceled".to_owned()),
        res = remote.read_file(&ctx, &remote_rel, remote_cap) => res,
    };
    match read_res {
        Ok(bytes) => {
            return Ok(Some(UploadTarget::RemoteBytes {
                bytes,
                archived: false,
            }));
        }
        Err(RemoteFsError::TooLarge(size)) => {
            return Err(format!(
                "{shown} is {size} bytes, over the {remote_cap} byte remote artifact limit"
            ));
        }
        Err(RemoteFsError::NotFound) => {
            // `daimyo-exec` returns NotFound for directories as well as missing paths.
        }
        Err(RemoteFsError::Conflict) => {
            return Err(format!("swarm sandbox conflict while reading {shown}"));
        }
        Err(RemoteFsError::Failed(msg)) => {
            return Err(format!("swarm sandbox failed to read {shown}: {msg}"));
        }
    }

    let dir_arg = if remote_rel.is_empty() {
        "."
    } else {
        &remote_rel
    };
    let out = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("artifact upload canceled".to_owned()),
        res = remote.exec(
            &ctx,
            RemoteExecRequest {
                command:
                    "if [ -d \"$ARTIFACT_TARGET\" ]; then tar -cf - -C \"$ARTIFACT_TARGET\" .; else exit 44; fi"
                        .to_owned(),
                cwd: String::new(),
                env: vec![("ARTIFACT_TARGET".to_owned(), dir_arg.to_owned())],
                stdin: Vec::new(),
                timeout: REMOTE_TAR_TIMEOUT,
                max_output_bytes: usize::try_from(remote_cap).unwrap_or(usize::MAX),
                read_only: true,
            },
        ) => res,
    }
    .map_err(|err| format!("swarm sandbox failed to inspect {shown}: {err}"))?;
    match &out.outcome {
        molecule_host::hooks::RemoteExecOutcome::Exited(44) => return Ok(None),
        molecule_host::hooks::RemoteExecOutcome::TimedOut => {
            return Err(format!("timed out archiving remote directory {shown}"));
        }
        molecule_host::hooks::RemoteExecOutcome::NotStarted(reason) => {
            return Err(format!(
                "did not start archiving remote directory {shown}: {reason}"
            ));
        }
        molecule_host::hooks::RemoteExecOutcome::Lost(reason) => {
            return Err(format!(
                "lost while archiving remote directory {shown}: {reason}"
            ));
        }
        molecule_host::hooks::RemoteExecOutcome::Signaled(sig) => {
            return Err(format!(
                "killed by signal {sig} archiving remote directory {shown}"
            ));
        }
        molecule_host::hooks::RemoteExecOutcome::Exited(0) => {}
        molecule_host::hooks::RemoteExecOutcome::Exited(code) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(format!(
                "failed to archive remote directory {shown} (exit {code}): {}",
                stderr.trim()
            ));
        }
    }
    if out.truncated() {
        return Err(format!(
            "packed archive of {shown} exceeds the {remote_cap} byte remote artifact limit"
        ));
    }
    Ok(Some(UploadTarget::RemoteBytes {
        bytes: out.stdout,
        archived: true,
    }))
}

/// Opens a file or directory strictly beneath `work_dir`, checking type and
/// pre-validating size bounds without following symlinks outside `/work`.
fn open_target(
    work_dir: &Path,
    rel: &Path,
    shown: &str,
    max_bytes: u64,
) -> Result<UploadTarget, FileError> {
    let root = open_root(work_dir)?;
    let target = dot(rel);
    let meta = cap_primitives::fs::stat(&root, target, FollowSymlinks::Yes)
        .map_err(|err| beneath_error(shown, err))?;
    if meta.is_file() {
        let file = cap_primitives::fs::open(&root, target, OpenOptions::new().read(true))
            .map_err(|err| beneath_error(shown, err))?;
        let file_meta = file.metadata()?;
        if !file_meta.is_file() {
            return Err(FileError::Invalid(format!("{shown} is not a regular file")));
        }
        if file_meta.len() > max_bytes {
            return Err(FileError::Invalid(format!(
                "{shown} is {} bytes, over the {max_bytes} byte artifact limit",
                file_meta.len()
            )));
        }
        Ok(UploadTarget::File { file })
    } else if meta.is_dir() {
        let dir = open_dir(&root, target, shown)?;
        let mut estimated = TAR_EOF_BYTES;
        if estimated > max_bytes {
            return Err(FileError::Invalid(format!(
                "packed archive of {shown} exceeds the {max_bytes} byte artifact limit"
            )));
        }
        estimate_tree_bytes(&dir, max_bytes, &mut estimated, shown)?;
        Ok(UploadTarget::Dir { dir })
    } else {
        Err(FileError::Invalid(format!(
            "{shown} is neither a regular file nor a directory"
        )))
    }
}

/// Walks `dir` (metadata only, never following symlinks) to reject obviously
/// oversized directory trees before opening an HTTP upload.
fn estimate_tree_bytes(
    dir: &std::fs::File,
    max_bytes: u64,
    acc: &mut u64,
    shown: &str,
) -> Result<(), FileError> {
    for entry in cap_primitives::fs::read_base_dir(dir)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        // Every tar entry needs at least one 512-byte header block.
        *acc = acc.saturating_add(512);
        if meta.is_file() {
            let rounded = round_up_512(meta.len());
            *acc = acc.saturating_add(rounded);
        }
        if *acc > max_bytes {
            return Err(FileError::Invalid(format!(
                "packed archive of {shown} exceeds the {max_bytes} byte artifact limit"
            )));
        }
        if meta.is_dir() {
            estimate_tree_bytes(&entry.open_dir()?, max_bytes, acc, shown)?;
        }
    }
    Ok(())
}

fn round_up_512(len: u64) -> u64 {
    let rem = len % 512;
    if rem == 0 {
        len
    } else {
        len.saturating_add(512 - rem)
    }
}

/// Streaming writer that chunks tar output into a bounded channel while
/// enforcing `max_bytes` on the exact serialized archive size.
struct CappedChannelWriter {
    tx: mpsc::Sender<std::io::Result<Bytes>>,
    buf: Vec<u8>,
    written: u64,
    max_bytes: u64,
    overflowed: Arc<AtomicBool>,
}

impl CappedChannelWriter {
    fn new(
        tx: mpsc::Sender<std::io::Result<Bytes>>,
        max_bytes: u64,
        overflowed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(CHUNK_BYTES),
            written: 0,
            max_bytes,
            overflowed,
        }
    }

    fn flush_buf(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = Bytes::from(std::mem::replace(
            &mut self.buf,
            Vec::with_capacity(CHUNK_BYTES),
        ));
        self.tx
            .blocking_send(Ok(chunk))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "upload canceled"))
    }
}

impl Write for CappedChannelWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let next = self.written.saturating_add(data.len() as u64);
        if next > self.max_bytes {
            self.overflowed.store(true, Ordering::SeqCst);
            let msg = format!(
                "packed archive exceeds the {} byte artifact limit",
                self.max_bytes
            );
            let _ = self
                .tx
                .blocking_send(Err(std::io::Error::other(msg.clone())));
            return Err(std::io::Error::other(msg));
        }
        self.written = next;
        let mut remaining = data;
        while !remaining.is_empty() {
            let space = CHUNK_BYTES - self.buf.len();
            let take = space.min(remaining.len());
            self.buf.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];
            if self.buf.len() == CHUNK_BYTES {
                self.flush_buf()?;
            }
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_buf()
    }
}

struct UploadStream {
    body: reqwest::Body,
    overflowed: Arc<AtomicBool>,
    stream_err: Arc<std::sync::Mutex<Option<String>>>,
    producer: Option<tokio::task::JoinHandle<()>>,
}

fn file_body_stream(file: std::fs::File, max_bytes: u64) -> UploadStream {
    let overflowed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&overflowed);
    let reader = ReaderStream::with_capacity(tokio::fs::File::from_std(file), CHUNK_BYTES);
    let mut total: u64 = 0;
    let stream = reader.map(move |item| match item {
        Ok(chunk) => {
            total = total.saturating_add(chunk.len() as u64);
            if total > max_bytes {
                flag.store(true, Ordering::SeqCst);
                Err(std::io::Error::other(format!(
                    "artifact exceeds the {max_bytes} byte artifact limit"
                )))
            } else {
                Ok(chunk)
            }
        }
        Err(err) => Err(err),
    });
    UploadStream {
        body: reqwest::Body::wrap_stream(stream),
        overflowed,
        stream_err: Arc::new(std::sync::Mutex::new(None)),
        producer: None,
    }
}

fn dir_tar_body_stream(dir: std::fs::File, max_bytes: u64) -> UploadStream {
    let overflowed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&overflowed);
    let stream_err = Arc::new(std::sync::Mutex::new(None));
    let err_slot = Arc::clone(&stream_err);
    let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(TAR_CHANNEL_CAPACITY);
    let err_tx = tx.clone();
    let producer = tokio::task::spawn_blocking(move || {
        let writer = CappedChannelWriter::new(tx, max_bytes, flag);
        let mut builder = tar::Builder::new(writer);
        let res = append_tree(&mut builder, &dir, Path::new(""))
            .and_then(|()| builder.into_inner().map_err(FileError::Io))
            .and_then(|mut writer| writer.flush_buf().map_err(FileError::Io));
        if let Err(err) = res {
            let msg = err.to_string();
            *err_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(msg.clone());
            let _ = err_tx.blocking_send(Err(std::io::Error::other(msg)));
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    UploadStream {
        body: reqwest::Body::wrap_stream(stream),
        overflowed,
        stream_err,
        producer: Some(producer),
    }
}

/// Uploads files or directories from `/work` to the run's Daimyo API artifact
/// endpoint using the live [`GrantsCell`] token.
pub struct ArtifactUploader {
    grants: Arc<GrantsCell>,
    client: reqwest::Client,
    max_bytes: u64,
}

impl ArtifactUploader {
    /// Creates an [`ArtifactUploader`] backed by live `grants` with the
    /// standard 1 GiB [`MAX_ARTIFACT_BYTES`] cap.
    pub fn new(grants: Arc<GrantsCell>) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .expect("artifact upload HTTP client");
        Self {
            grants,
            client,
            max_bytes: MAX_ARTIFACT_BYTES,
        }
    }

    /// Overrides the maximum artifact size in bytes (used in tests).
    #[cfg(test)]
    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Handles one `mcp__daimyo__upload_artifact` tool invocation.
    pub async fn invoke(
        &self,
        work_dir: &Path,
        task_id: &str,
        args_json: &str,
        cancel: CancellationToken,
        events_tx: Option<&mpsc::UnboundedSender<AgentEvent>>,
        artifact_tx: Option<&mpsc::UnboundedSender<UploadedArtifact>>,
    ) -> anyhow::Result<ToolOutput> {
        self.invoke_with_remote(
            work_dir,
            task_id,
            args_json,
            cancel,
            events_tx,
            artifact_tx,
            None,
        )
        .await
    }

    /// Handles one `mcp__daimyo__upload_artifact` invocation, checking the
    /// active remote swarm sandbox before falling back to local `work_dir`.
    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_with_remote(
        &self,
        work_dir: &Path,
        task_id: &str,
        args_json: &str,
        cancel: CancellationToken,
        events_tx: Option<&mpsc::UnboundedSender<AgentEvent>>,
        artifact_tx: Option<&mpsc::UnboundedSender<UploadedArtifact>>,
        remote: Option<&Arc<dyn RemoteWorkspace>>,
    ) -> anyhow::Result<ToolOutput> {
        match self
            .run_upload(
                work_dir,
                task_id,
                args_json,
                cancel,
                events_tx,
                artifact_tx,
                remote,
            )
            .await
        {
            Ok(out) => Ok(out),
            Err(msg) => Ok(error_output(msg)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_upload(
        &self,
        work_dir: &Path,
        task_id: &str,
        args_json: &str,
        cancel: CancellationToken,
        events_tx: Option<&mpsc::UnboundedSender<AgentEvent>>,
        artifact_tx: Option<&mpsc::UnboundedSender<UploadedArtifact>>,
        remote: Option<&Arc<dyn RemoteWorkspace>>,
    ) -> Result<ToolOutput, String> {
        if task_id.is_empty() {
            return Err("no active task for artifact upload".to_owned());
        }
        let validated_task = TaskId::new(task_id.to_owned())
            .map_err(|err| format!("invalid active task id for artifact upload: {err}"))?;

        let args: UploadArgs = serde_json::from_str(args_json)
            .map_err(|err| format!("invalid arguments for {UPLOAD_ARTIFACT_TOOL}: {err}"))?;
        let rel = normalize_work_path(&args.path).map_err(|err| err.to_string())?;
        if let Some(name) = args.name.as_deref() {
            validate_artifact_name(name)?;
        }

        let current = self.grants.current();
        if let Workload::Task(grant_task) = &current.file.workload
            && grant_task != &validated_task
        {
            return Err("active task does not match the run's task grant".to_owned());
        }
        let (api_url, api_token) = current
            .daimyo_api()
            .ok_or_else(|| "the run holds no Daimyo API grant".to_owned())?;
        let api_url = api_url.clone();
        let token = api_token.expose().to_owned();

        let target = if let Some(remote_ws) = remote {
            match try_open_remote_target(
                remote_ws.as_ref(),
                &rel,
                &args.path,
                self.max_bytes,
                cancel.clone(),
            )
            .await?
            {
                Some(remote_target) => remote_target,
                None => {
                    let work = work_dir.to_path_buf();
                    let rel_for_open = rel.clone();
                    let shown = args.path.clone();
                    let max_bytes = self.max_bytes;
                    tokio::task::spawn_blocking(move || {
                        open_target(&work, &rel_for_open, &shown, max_bytes)
                    })
                    .await
                    .map_err(|err| format!("failed to inspect workspace path: {err}"))?
                    .map_err(|err| err.to_string())?
                }
            }
        } else {
            let work = work_dir.to_path_buf();
            let rel_for_open = rel.clone();
            let shown = args.path.clone();
            let max_bytes = self.max_bytes;
            tokio::task::spawn_blocking(move || {
                open_target(&work, &rel_for_open, &shown, max_bytes)
            })
            .await
            .map_err(|err| format!("failed to inspect workspace path: {err}"))?
            .map_err(|err| err.to_string())?
        };

        let archived = matches!(
            target,
            UploadTarget::Dir { .. } | UploadTarget::RemoteBytes { archived: true, .. }
        );
        let name = match args.name {
            Some(name) => name,
            None => derive_artifact_name(&rel, archived)?,
        };
        let url = api_url
            .join(&format!("v1/tasks/{validated_task}/artifacts/{name}"))
            .map_err(|err| format!("artifact URL: {err}"))?;

        let UploadStream {
            body,
            overflowed,
            stream_err,
            producer,
        } = match target {
            UploadTarget::File { file } => file_body_stream(file, self.max_bytes),
            UploadTarget::Dir { dir } => dir_tar_body_stream(dir, self.max_bytes),
            UploadTarget::RemoteBytes { bytes, .. } => UploadStream {
                body: reqwest::Body::from(bytes),
                overflowed: Arc::new(AtomicBool::new(false)),
                stream_err: Arc::new(std::sync::Mutex::new(None)),
                producer: None,
            },
        };

        let request = self
            .client
            .put(url)
            .bearer_auth(&token)
            .header(http::header::CONTENT_TYPE, "application/octet-stream")
            .body(body);

        let send_result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                if let Some(handle) = producer {
                    handle.abort();
                }
                return Err("artifact upload canceled".to_owned());
            }
            resp = request.send() => resp,
        };

        if let Some(handle) = producer {
            let _ = handle.await;
        }

        if overflowed.load(Ordering::SeqCst) {
            return Err(format!(
                "artifact {name:?} exceeds the {} byte limit",
                self.max_bytes
            ));
        }

        let response = match send_result {
            Ok(resp) => resp,
            Err(err) => {
                if let Some(cause) = stream_err
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    return Err(format!("artifact upload failed: {cause}"));
                }
                return Err(format!("artifact upload failed: {err}"));
            }
        };
        if !response.status().is_success() {
            let status = response.status();
            let detail = response
                .json::<Value>()
                .await
                .ok()
                .and_then(|val| val.get("detail").and_then(Value::as_str).map(str::to_owned));
            return Err(match detail {
                Some(detail) => format!("artifact upload refused ({status}): {detail}"),
                None => format!("artifact upload refused ({status})"),
            });
        }
        let doc: ArtifactDoc = response
            .json()
            .await
            .map_err(|err| format!("decoding artifact upload response: {err}"))?;

        let uri = format!("/v1/tasks/{validated_task}/artifacts/{name}");
        if let Some(tx) = events_tx {
            let _ = tx.send(AgentEvent::Artifact {
                name: name.clone(),
                uri: uri.clone(),
                data: None,
            });
        }
        if let Some(tx) = artifact_tx {
            let _ = tx.send(UploadedArtifact {
                name: name.clone(),
                uri: uri.clone(),
                key: doc.key.clone(),
                size: doc.size,
                archived,
            });
        }

        let payload = json!({
            "name": name,
            "uri": uri,
            "key": doc.key,
            "size": doc.size,
            "archived": archived,
        });
        let text = payload.to_string();
        Ok(ToolOutput {
            text: text.clone(),
            blocks: Vec::new(),
            structured_json: Some(text),
            meta_json: None,
            is_error: false,
        })
    }
}

fn error_output(msg: String) -> ToolOutput {
    ToolOutput {
        text: msg,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: true,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::Mutex;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::put;
    use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
    use daimyo_types::ids::{SessionId, TaskId};
    use daimyo_types::workload::Workload;

    use super::*;

    struct CapturedUpload {
        task: String,
        name: String,
        auth: Option<String>,
        body: Vec<u8>,
    }

    #[derive(Default)]
    struct FakeArtifactsApi {
        uploads: Mutex<Vec<CapturedUpload>>,
        forced_status: Mutex<Option<(StatusCode, Value)>>,
        delay: Mutex<Option<Duration>>,
    }

    async fn handle_put(
        State(api): State<Arc<FakeArtifactsApi>>,
        AxumPath((task, name)): AxumPath<(String, String)>,
        headers: HeaderMap,
        body: Bytes,
    ) -> impl IntoResponse {
        let delay = *api.delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if let Some((status, payload)) = api.forced_status.lock().unwrap().clone() {
            return (status, axum::Json(payload)).into_response();
        }
        let auth = headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let size = body.len() as u64;
        api.uploads.lock().unwrap().push(CapturedUpload {
            task: task.clone(),
            name: name.clone(),
            auth,
            body: body.to_vec(),
        });
        let key = format!("tasks/proj/agent/2026/11/{task}/artifacts/{name}");
        (
            StatusCode::OK,
            axum::Json(json!({ "key": key, "size": size })),
        )
            .into_response()
    }

    async fn spawn_fake_api() -> (Arc<FakeArtifactsApi>, url::Url, tokio::task::JoinHandle<()>) {
        let api = Arc::new(FakeArtifactsApi::default());
        let app = Router::new()
            .route("/v1/tasks/{task}/artifacts/{name}", put(handle_put))
            .with_state(Arc::clone(&api));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        let url: url::Url = format!("http://{addr}/").parse().unwrap();
        (api, url, server)
    }

    fn grants_with_api(workload: Workload, url: &url::Url, token: &str) -> GrantsFile {
        GrantsFile::new(
            workload,
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo_api".to_owned(),
                upstream: url.clone(),
                token: SecretString::new(token),
            }],
        )
    }

    fn scratch_dir(label: &str) -> (PathBuf, PathBuf, PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "daimyo-molecule-artifacts-{label}-{}",
            ulid::Ulid::generate()
        ));
        let work = base.join("work");
        let outside = base.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret.txt"), b"top-secret").unwrap();
        (base, work, outside)
    }

    #[test]
    fn normalize_work_path_accepts_work_aliases_and_rejects_escapes() {
        assert_eq!(
            normalize_work_path("report.json").unwrap(),
            PathBuf::from("report.json")
        );
        assert_eq!(
            normalize_work_path("./out/a.txt").unwrap(),
            PathBuf::from("out/a.txt")
        );
        assert_eq!(normalize_work_path(".").unwrap(), PathBuf::new());
        assert_eq!(normalize_work_path("/work").unwrap(), PathBuf::new());
        assert_eq!(normalize_work_path("/work/").unwrap(), PathBuf::new());
        assert_eq!(
            normalize_work_path("/work/out/a.txt").unwrap(),
            PathBuf::from("out/a.txt")
        );
        assert_eq!(
            normalize_work_path("/work//out/a.txt").unwrap(),
            PathBuf::from("out/a.txt")
        );
        assert_eq!(normalize_work_path("/workspace").unwrap(), PathBuf::new());
        assert_eq!(
            normalize_work_path("/workspace/dist/app.js").unwrap(),
            PathBuf::from("dist/app.js")
        );

        for bad in [
            "",
            "/etc/passwd",
            "/work2/a.txt",
            "/memory/store/MEMORY.md",
            "../secret.txt",
            "a/../../secret.txt",
            "/work/../secret.txt",
            "/work//../secret.txt",
            "/workspace/../secret.txt",
        ] {
            assert!(
                normalize_work_path(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn upload_regular_file_streams_bytes_emits_events_and_reflects_live_grant_rotation() {
        let (base, work, _) = scratch_dir("file");
        let (api, url, server) = spawn_fake_api().await;
        std::fs::create_dir_all(work.join("out")).unwrap();
        std::fs::write(work.join("out/report.json"), b"{\"ok\":true}").unwrap();

        let task_id = TaskId::generate();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok-1",
        )));
        let uploader = ArtifactUploader::new(Arc::clone(&grants));
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (art_tx, mut art_rx) = mpsc::unbounded_channel();

        let out = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"/work/out/report.json"}"#,
                CancellationToken::new(),
                Some(&events_tx),
                Some(&art_tx),
            )
            .await
            .unwrap();
        assert!(!out.is_error, "unexpected error: {}", out.text);
        let parsed: Value = serde_json::from_str(&out.text).unwrap();
        assert_eq!(parsed["name"], "report.json");
        assert_eq!(parsed["size"], 11);
        assert_eq!(parsed["archived"], false);
        let expected_uri = format!("/v1/tasks/{task_id}/artifacts/report.json");
        assert_eq!(parsed["uri"], expected_uri);
        assert_eq!(out.structured_json.as_deref(), Some(out.text.as_str()));

        let ev = events_rx.try_recv().unwrap();
        assert_eq!(
            ev,
            AgentEvent::Artifact {
                name: "report.json".to_owned(),
                uri: expected_uri.clone(),
                data: None,
            }
        );
        let rec = art_rx.try_recv().unwrap();
        assert_eq!(rec.name, "report.json");
        assert_eq!(rec.uri, expected_uri);
        assert_eq!(rec.size, 11);
        assert!(!rec.archived);

        // Rotate the DaimyoApi token live and upload via /workspace alias + custom name.
        grants.replace(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok-2",
        ));
        let out2 = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"/workspace/out/report.json","name":"custom-v2.json"}"#,
                CancellationToken::new(),
                Some(&events_tx),
                Some(&art_tx),
            )
            .await
            .unwrap();
        assert!(!out2.is_error, "unexpected error: {}", out2.text);

        let uploads = api.uploads.lock().unwrap();
        assert_eq!(uploads.len(), 2);
        assert_eq!(uploads[0].task, task_id.as_str());
        assert_eq!(uploads[0].name, "report.json");
        assert_eq!(uploads[0].auth.as_deref(), Some("Bearer tok-1"));
        assert_eq!(uploads[0].body, b"{\"ok\":true}");
        assert_eq!(uploads[1].name, "custom-v2.json");
        assert_eq!(uploads[1].auth.as_deref(), Some("Bearer tok-2"));
        assert_eq!(uploads[1].body, b"{\"ok\":true}");

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn upload_directory_packs_tar_without_following_symlinks() {
        let (base, work, outside) = scratch_dir("dir");
        let (api, url, server) = spawn_fake_api().await;

        let bundle = work.join("bundle");
        std::fs::create_dir_all(bundle.join("nested")).unwrap();
        std::fs::write(bundle.join("readme.txt"), b"hello bundle").unwrap();
        std::fs::write(bundle.join("nested/data.bin"), b"\x00\x01\x02\x03").unwrap();
        std::os::unix::fs::symlink(outside.join("secret.txt"), bundle.join("leak.txt")).unwrap();

        let task_id = TaskId::generate();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok",
        )));
        let uploader = ArtifactUploader::new(grants);
        let (art_tx, mut art_rx) = mpsc::unbounded_channel();

        let out = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"bundle"}"#,
                CancellationToken::new(),
                None,
                Some(&art_tx),
            )
            .await
            .unwrap();
        assert!(!out.is_error, "unexpected error: {}", out.text);
        let parsed: Value = serde_json::from_str(&out.text).unwrap();
        assert_eq!(parsed["name"], "bundle.tar");
        assert_eq!(parsed["archived"], true);
        assert!(art_rx.try_recv().unwrap().archived);

        // Also upload the workspace root itself -> defaults to workspace.tar.
        let root_out = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"/work"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!root_out.is_error, "unexpected error: {}", root_out.text);
        let root_parsed: Value = serde_json::from_str(&root_out.text).unwrap();
        assert_eq!(root_parsed["name"], "workspace.tar");
        assert_eq!(root_parsed["archived"], true);

        let uploads = api.uploads.lock().unwrap();
        assert_eq!(uploads.len(), 2);
        let tar_bytes = &uploads[0].body;
        // Secret bytes from the outside symlink target must never appear in the tar.
        assert!(
            !tar_bytes
                .windows(b"top-secret".len())
                .any(|w| w == b"top-secret"),
            "symlink target contents leaked into tar archive"
        );

        let mut archive = tar::Archive::new(Cursor::new(tar_bytes));
        let mut files = HashMap::new();
        let mut saw_symlink = false;
        for entry in archive.entries().unwrap() {
            let mut entry = entry.unwrap();
            let path = entry.path().unwrap().to_string_lossy().into_owned();
            if entry.header().entry_type().is_symlink() {
                assert_eq!(path, "leak.txt");
                saw_symlink = true;
            } else if entry.header().entry_type().is_file() {
                let mut content = Vec::new();
                std::io::Read::read_to_end(&mut entry, &mut content).unwrap();
                files.insert(path, content);
            }
        }
        assert!(saw_symlink, "symlink entry should be archived as a link");
        assert_eq!(
            files.get("readme.txt").map(Vec::as_slice),
            Some(&b"hello bundle"[..])
        );
        assert_eq!(
            files.get("nested/data.bin").map(Vec::as_slice),
            Some(&b"\x00\x01\x02\x03"[..])
        );

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn rejects_path_traversal_and_escaping_symlinks_without_hitting_api() {
        let (base, work, outside) = scratch_dir("escape");
        let (api, url, server) = spawn_fake_api().await;
        std::os::unix::fs::symlink(&outside, work.join("abs_dir")).unwrap();
        std::os::unix::fs::symlink("../outside", work.join("rel_dir")).unwrap();
        std::os::unix::fs::symlink(outside.join("secret.txt"), work.join("leaf_link")).unwrap();

        let task_id = TaskId::generate();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok",
        )));
        let uploader = ArtifactUploader::new(grants);

        for path in [
            "../outside/secret.txt",
            "/etc/passwd",
            "/work/../outside/secret.txt",
            "/workspace/../outside/secret.txt",
            "abs_dir/secret.txt",
            "rel_dir/secret.txt",
            "abs_dir",
            "rel_dir",
            "leaf_link",
            "does-not-exist.txt",
        ] {
            let args = json!({ "path": path }).to_string();
            let out = uploader
                .invoke(
                    &work,
                    task_id.as_str(),
                    &args,
                    CancellationToken::new(),
                    None,
                    None,
                )
                .await
                .unwrap();
            assert!(out.is_error, "{path} must be rejected, got: {}", out.text);
        }
        assert!(
            api.uploads.lock().unwrap().is_empty(),
            "no HTTP request may be sent for rejected paths"
        );

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn enforces_artifact_name_validation_and_size_bounds() {
        let (base, work, _) = scratch_dir("bounds");
        let (api, url, server) = spawn_fake_api().await;
        std::fs::write(work.join("big.bin"), vec![b'a'; 2048]).unwrap();
        std::fs::create_dir_all(work.join("dir")).unwrap();
        std::fs::write(work.join("dir/file.bin"), vec![b'b'; 600]).unwrap();

        let task_id = TaskId::generate();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok",
        )));
        let uploader = ArtifactUploader::new(grants).with_max_bytes(1024);

        // Invalid artifact names fail before any upload.
        let too_long = "a".repeat(129);
        for bad_name in ["", ".", "..", "bad name.txt", "sub/file.txt", &too_long] {
            let args = json!({ "path": "big.bin", "name": bad_name }).to_string();
            let out = uploader
                .invoke(
                    &work,
                    task_id.as_str(),
                    &args,
                    CancellationToken::new(),
                    None,
                    None,
                )
                .await
                .unwrap();
            assert!(out.is_error, "name {bad_name:?} must be rejected");
            assert!(out.text.contains("invalid artifact name"), "{}", out.text);
        }

        // Oversized regular file fails before hitting API.
        let big_out = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"big.bin"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(big_out.is_error);
        assert!(big_out.text.contains("limit"), "{}", big_out.text);

        // Directory whose tar archive (512 header + 1024 padded data + 1024 EOF = 2560)
        // exceeds the 1024-byte cap fails before hitting API.
        let dir_out = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"dir"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(dir_out.is_error);
        assert!(dir_out.text.contains("limit"), "{}", dir_out.text);
        assert!(api.uploads.lock().unwrap().is_empty());

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn propagates_api_errors_and_honors_cancellation() {
        let (base, work, _) = scratch_dir("errors");
        let (api, url, server) = spawn_fake_api().await;
        std::fs::write(work.join("note.txt"), b"hello").unwrap();

        let task_id = TaskId::generate();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "tok",
        )));
        let uploader = ArtifactUploader::new(grants);
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (art_tx, mut art_rx) = mpsc::unbounded_channel();

        *api.forced_status.lock().unwrap() = Some((
            StatusCode::CONFLICT,
            json!({ "detail": "task is succeeded; artifacts are accepted only until the task ends" }),
        ));
        let conflict = uploader
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"note.txt"}"#,
                CancellationToken::new(),
                Some(&events_tx),
                Some(&art_tx),
            )
            .await
            .unwrap();
        assert!(conflict.is_error);
        assert!(conflict.text.contains("409"), "{}", conflict.text);
        assert!(
            conflict.text.contains("accepted only until the task ends"),
            "{}",
            conflict.text
        );
        assert!(events_rx.try_recv().is_err());
        assert!(art_rx.try_recv().is_err());

        // Cancellation aborts a slow upload promptly.
        *api.forced_status.lock().unwrap() = None;
        *api.delay.lock().unwrap() = Some(Duration::from_secs(30));
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            trigger.cancel();
        });
        let canceled = tokio::time::timeout(
            Duration::from_secs(5),
            uploader.invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"note.txt"}"#,
                cancel,
                None,
                None,
            ),
        )
        .await
        .expect("upload did not abort on cancel")
        .unwrap();
        assert!(canceled.is_error);
        assert!(canceled.text.contains("canceled"), "{}", canceled.text);

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn guards_one_shot_task_and_session_turn_semantics() {
        let (base, work, _) = scratch_dir("semantics");
        let (api, url, server) = spawn_fake_api().await;
        std::fs::write(work.join("out.txt"), b"ok").unwrap();

        // One-shot task: refuses empty task id and mismatched task id.
        let task_id = TaskId::generate();
        let other_task = TaskId::generate();
        let task_grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "task-tok",
        )));
        let task_uploader = ArtifactUploader::new(task_grants);
        let no_active = task_uploader
            .invoke(
                &work,
                "",
                r#"{"path":"out.txt"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(no_active.is_error);
        assert!(
            no_active.text.contains("no active task"),
            "{}",
            no_active.text
        );

        let mismatch = task_uploader
            .invoke(
                &work,
                other_task.as_str(),
                r#"{"path":"out.txt"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(mismatch.is_error);
        assert!(
            mismatch.text.contains("does not match"),
            "{}",
            mismatch.text
        );

        // Session run: uploads to the active turn's TaskId, NEVER the SessionId.
        let session_id = SessionId::generate();
        let turn_task = TaskId::generate();
        let session_grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Session(session_id.clone()),
            &url,
            "session-tok",
        )));
        let session_uploader = ArtifactUploader::new(session_grants);
        let ok = session_uploader
            .invoke(
                &work,
                turn_task.as_str(),
                r#"{"path":"out.txt"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!ok.is_error, "unexpected error: {}", ok.text);

        {
            let uploads = api.uploads.lock().unwrap();
            assert_eq!(uploads.len(), 1);
            assert_eq!(uploads[0].task, turn_task.as_str());
            assert_ne!(uploads[0].task, session_id.as_str());
            assert_eq!(uploads[0].auth.as_deref(), Some("Bearer session-tok"));
        }

        // Run without a DaimyoApi grant returns a clear error.
        let no_api_grants = Arc::new(GrantsCell::new(GrantsFile::new(
            Workload::Task(task_id.clone()),
            Vec::new(),
        )));
        let no_api = ArtifactUploader::new(no_api_grants)
            .invoke(
                &work,
                task_id.as_str(),
                r#"{"path":"out.txt"}"#,
                CancellationToken::new(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(no_api.is_error);
        assert!(
            no_api.text.contains("no Daimyo API grant"),
            "{}",
            no_api.text
        );

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    struct MockRemoteWorkspace {
        files: HashMap<String, Vec<u8>>,
        dirs: HashMap<String, Vec<u8>>,
        fail_oversized: Option<(String, u64)>,
        last_exec_env: Mutex<Vec<(String, String)>>,
    }

    #[async_trait::async_trait]
    impl RemoteWorkspace for MockRemoteWorkspace {
        async fn describe(&self) -> anyhow::Result<molecule_host::hooks::RemoteWorkspaceInfo> {
            Ok(molecule_host::hooks::RemoteWorkspaceInfo {
                description: "mock".to_owned(),
                commands: Vec::new(),
            })
        }

        async fn exec(
            &self,
            _ctx: &RemoteCallContext,
            req: RemoteExecRequest,
        ) -> anyhow::Result<molecule_host::hooks::RemoteExecOutput> {
            *self.last_exec_env.lock().unwrap() = req.env.clone();
            let target = req
                .env
                .iter()
                .find(|(k, _)| k == "ARTIFACT_TARGET")
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            if let Some(tar_bytes) = self.dirs.get(target) {
                return Ok(molecule_host::hooks::RemoteExecOutput {
                    outcome: molecule_host::hooks::RemoteExecOutcome::Exited(0),
                    stdout: tar_bytes.clone(),
                    ..Default::default()
                });
            }
            Ok(molecule_host::hooks::RemoteExecOutput {
                outcome: molecule_host::hooks::RemoteExecOutcome::Exited(44),
                ..Default::default()
            })
        }

        async fn read_file(
            &self,
            _ctx: &RemoteCallContext,
            path: &str,
            _max_bytes: u64,
        ) -> Result<Vec<u8>, RemoteFsError> {
            if let Some((oversized, size)) = &self.fail_oversized
                && path == oversized
            {
                return Err(RemoteFsError::TooLarge(*size));
            }
            self.files.get(path).cloned().ok_or(RemoteFsError::NotFound)
        }

        async fn write_file(
            &self,
            _ctx: &RemoteCallContext,
            _path: &str,
            _content: Vec<u8>,
            _expect: Option<Vec<u8>>,
        ) -> Result<(), RemoteFsError> {
            unimplemented!()
        }

        async fn glob(
            &self,
            _ctx: &RemoteCallContext,
            _pattern: &str,
        ) -> anyhow::Result<Vec<String>> {
            unimplemented!()
        }

        async fn grep(
            &self,
            _ctx: &RemoteCallContext,
            _pattern: &str,
            _path: &str,
            _max_matches: usize,
        ) -> anyhow::Result<Vec<molecule_host::hooks::RemoteGrepMatch>> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn uploads_file_and_dir_from_remote_workspace_and_falls_back_locally() {
        let base = std::env::temp_dir().join(format!(
            "daimyo-artifact-remote-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let work = base.join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(work.join("local-only.txt"), b"from-local").unwrap();

        let (api, url, server) = spawn_fake_api().await;
        let task_id = TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V1").unwrap();
        let grants = Arc::new(GrantsCell::new(grants_with_api(
            Workload::Task(task_id.clone()),
            &url,
            "remote-tok",
        )));
        let uploader = ArtifactUploader::new(grants);

        let mut files = HashMap::new();
        files.insert("dist/app.js".to_owned(), b"console.log(1);".to_vec());
        let mut dirs = HashMap::new();
        dirs.insert("preview".to_owned(), b"fake-tar-bytes".to_vec());
        let remote: Arc<dyn RemoteWorkspace> = Arc::new(MockRemoteWorkspace {
            files,
            dirs,
            fail_oversized: Some(("huge.bin".to_owned(), MAX_REMOTE_ARTIFACT_BYTES + 1)),
            last_exec_env: Mutex::new(Vec::new()),
        });

        // 1. Regular file present only in remote swarm sandbox uploads cleanly.
        let file_out = uploader
            .invoke_with_remote(
                &work,
                task_id.as_str(),
                r#"{"path":"/work/dist/app.js"}"#,
                CancellationToken::new(),
                None,
                None,
                Some(&remote),
            )
            .await
            .unwrap();
        assert!(!file_out.is_error, "file upload failed: {}", file_out.text);
        let file_json: Value = serde_json::from_str(&file_out.text).unwrap();
        assert_eq!(file_json["name"], "app.js");
        assert_eq!(file_json["archived"], false);

        // 2. Directory present only in remote swarm sandbox packs via tar with .tar suffix.
        let dir_out = uploader
            .invoke_with_remote(
                &work,
                task_id.as_str(),
                r#"{"path":"preview"}"#,
                CancellationToken::new(),
                None,
                None,
                Some(&remote),
            )
            .await
            .unwrap();
        assert!(!dir_out.is_error, "dir upload failed: {}", dir_out.text);
        let dir_json: Value = serde_json::from_str(&dir_out.text).unwrap();
        assert_eq!(dir_json["name"], "preview.tar");
        assert_eq!(dir_json["archived"], true);

        // 3. Missing in remote sandbox falls back cleanly to local /work.
        let local_out = uploader
            .invoke_with_remote(
                &work,
                task_id.as_str(),
                r#"{"path":"local-only.txt"}"#,
                CancellationToken::new(),
                None,
                None,
                Some(&remote),
            )
            .await
            .unwrap();
        assert!(
            !local_out.is_error,
            "local fallback failed: {}",
            local_out.text
        );

        // 4. Oversized remote file returns explicit error.
        let big_out = uploader
            .invoke_with_remote(
                &work,
                task_id.as_str(),
                r#"{"path":"huge.bin"}"#,
                CancellationToken::new(),
                None,
                None,
                Some(&remote),
            )
            .await
            .unwrap();
        assert!(big_out.is_error);
        assert!(
            big_out.text.contains("remote artifact limit"),
            "{}",
            big_out.text
        );

        let uploads = api.uploads.lock().unwrap();
        assert_eq!(uploads.len(), 3);
        assert_eq!(uploads[0].name, "app.js");
        assert_eq!(uploads[0].body, b"console.log(1);");
        assert_eq!(uploads[1].name, "preview.tar");
        assert_eq!(uploads[1].body, b"fake-tar-bytes");
        assert_eq!(uploads[2].name, "local-only.txt");
        assert_eq!(uploads[2].body, b"from-local");
        drop(uploads);

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }
}
