//! Tool files (§9.6): a `tools/call` that names a workspace file is carried
//! out here, as one plain HTTP request through an `http` grant, instead of
//! being forwarded to the MCP server with the file as base64 inside JSON.
//!
//! This is a Daimyo convention, configured per tool on the `mcp` grant's
//! `files` rules. An upload passes `{"$file": "<path>"}` as the argument the
//! rule names; a download passes a string `"$out"`. The sidecar holds the
//! `http` grant's credential and a view of the agent's files, so it streams
//! the bytes itself and answers the call with a small tool result: the file's
//! contents never pass through the model or the JSON-RPC body.
//!
//! [`plan`] is pure and decides what a request body asks for. The broker
//! runs a planned transfer only after the MCP proxy's replay guard,
//! allowlist, policy decision, approval and audit have passed
//! ([`crate::mcp::forward`]), so a brokered call is gated and audited under
//! the same tool name as a forwarded one, and a denied call moves no bytes.
//!
//! A path resolves inside one root: `/workspace` (through the sidecar's
//! writable alias, §11c.2) or one of the agent's `/mnt/<name>` mounts
//! (§11c.4). It may not hold `..`, its symlinks are resolved and must stay
//! inside that root, and the file is then opened component by component
//! without following links, so a path swapped for a symlink in between
//! cannot reach the sidecar's own files.

use std::ffi::OsString;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::mounts::{MOUNT_ROOT, PodMount};
use daimyo_types::tool_files::{
    FILE_KEY, McpFileDownload, McpFileRule, McpFileUpload, OUT_KEY, PathTemplate, file_reference,
};
use http::{HeaderName, HeaderValue, Method, Request, StatusCode, header};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, StreamBody};
use hyper::body::{Frame, Incoming};
use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::{Credential, PathRule};

/// Where the agent sees its workspace.
const WORKSPACE: &str = "/workspace";

/// The sidecar's writable alias of the whole workspace (§11c.2).
const LIVE_WORKSPACE: &str = "/live-workspace";

/// The largest file one call moves, as for one file input (§11c.2, §17).
const MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// How long one transfer may take, as for one input delivery (§11c.2).
const TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// How much of the upstream's answer a tool result carries.
const RESPONSE_LIMIT: usize = 16 * 1024;

/// JSON-RPC "invalid params": a file argument the call may not carry.
const INVALID_PARAMS: i64 = -32602;

/// JSON-RPC "invalid request": a batch carrying a file argument.
const INVALID_REQUEST: i64 = -32600;

/// Numbers the temporary files of this process.
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

/// The request body of a brokered transfer: a file stream, or nothing.
pub type FileBody = UnsyncBoxBody<Bytes, std::io::Error>;

/// The upstream client brokered transfers use: the proxy's connector, so
/// the same roots are trusted, with a body that streams a file.
pub type FilesClient = hyper_util::client::legacy::Client<crate::proxy::Connector, FileBody>;

/// One mounted claim as the sidecar sees it (§11c.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountRoot {
    /// The mount's name: the agent names its files `/mnt/<name>/…`.
    pub name: String,
    /// Where the sidecar has it mounted; `/mnt/<name>` in a pod.
    pub dir: PathBuf,
    /// Whether the mount is read-only.
    pub read_only: bool,
}

/// The directories a `$file` or `$out` path may resolve inside.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileRoots {
    /// The writable alias of `/workspace`; `None`, or a path that is not a
    /// directory, on a pod whose sidecar does not mount the workspace.
    workspace: Option<PathBuf>,
    /// The agent's mounts.
    mounts: Vec<MountRoot>,
}

impl FileRoots {
    /// Roots at explicit directories.
    pub fn new(workspace: Option<PathBuf>, mounts: Vec<MountRoot>) -> Self {
        Self { workspace, mounts }
    }

    /// The pod's own layout: the workspace alias at `/live-workspace`, and
    /// the mounts `DAIMYO_MOUNTS` names (§13.3), which the launcher mounts
    /// into the sidecar at the paths the agent sees. A value that does not
    /// parse yields no mounts, with a warning.
    pub fn from_env() -> Self {
        let mounts = match std::env::var(daimyo_types::contract::env::MOUNTS) {
            Ok(raw) => match serde_json::from_str::<Vec<PodMount>>(&raw) {
                Ok(mounts) => mounts
                    .into_iter()
                    .map(|mount| MountRoot {
                        name: mount.name,
                        dir: PathBuf::from(mount.path),
                        read_only: mount.read_only,
                    })
                    .collect(),
                Err(error) => {
                    tracing::warn!(%error, "DAIMYO_MOUNTS does not parse; no mount is addressable");
                    Vec::new()
                }
            },
            Err(_) => Vec::new(),
        };
        Self::new(Some(PathBuf::from(LIVE_WORKSPACE)), mounts)
    }

    /// Finds the root `path` names and its segments below it.
    ///
    /// `/mnt/<name>/…` is that mount; `/workspace/…` and a relative path are
    /// the workspace; any other absolute path is refused. No segment may be
    /// `..`, and the path must name something below its root.
    fn locate(&self, path: &str) -> Result<Located, String> {
        if path.is_empty() || path.contains('\0') {
            return Err("the path is empty or malformed".to_owned());
        }
        let (root, shown_root, read_only, rest) = if let Some(rest) = below(path, MOUNT_ROOT) {
            let (name, rest) = rest.split_once('/').unwrap_or((rest, ""));
            let Some(mount) = self.mounts.iter().find(|mount| mount.name == name) else {
                let known: Vec<&str> = self.mounts.iter().map(|m| m.name.as_str()).collect();
                return Err(format!(
                    "{path}: no mount named {name:?} (mounts: {})",
                    if known.is_empty() {
                        "none".to_owned()
                    } else {
                        known.join(", ")
                    }
                ));
            };
            (
                mount.dir.clone(),
                format!("{MOUNT_ROOT}/{}", mount.name),
                mount.read_only,
                rest,
            )
        } else {
            let rest = match below(path, WORKSPACE) {
                Some(rest) => rest,
                None if path.starts_with('/') => {
                    return Err(format!(
                        "{path} is outside {WORKSPACE} and the mounts under {MOUNT_ROOT}"
                    ));
                }
                None => path,
            };
            let Some(workspace) = self.workspace.as_ref().filter(|dir| dir.is_dir()) else {
                return Err(format!(
                    "this pod's sidecar has no writable view of {WORKSPACE}, so a workspace file \
                     cannot be sent or saved by path here; only paths under {MOUNT_ROOT} can"
                ));
            };
            (workspace.clone(), WORKSPACE.to_owned(), false, rest)
        };
        let mut segments = Vec::new();
        for segment in rest.split('/') {
            match segment {
                "" | "." => {}
                ".." => return Err(format!("{path} may not hold a .. segment")),
                segment => segments.push(segment.to_owned()),
            }
        }
        if segments.is_empty() {
            return Err(format!("{path} names a directory, not a file"));
        }
        Ok(Located {
            shown: format!("{shown_root}/{}", segments.join("/")),
            root,
            shown_root,
            read_only,
            segments,
        })
    }

    /// Opens the regular file `path` names for reading, with its size.
    fn open(&self, path: &str) -> Result<Source, String> {
        let located = self.locate(path)?;
        let shown = &located.shown;
        let root = canonical_root(&located)?;
        let wanted = located
            .segments
            .iter()
            .fold(root.clone(), |dir, segment| dir.join(segment));
        let real = std::fs::canonicalize(&wanted).map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => format!("no such file: {shown}"),
            _ => format!("{shown} cannot be read: {error}"),
        })?;
        let relative = inside(&real, &root, &located)?;
        let Some((name, parents)) = relative.split_last() else {
            return Err(format!("{shown} is a directory, not a file"));
        };
        let moved = |_| format!("{shown} changed while it was being opened");
        let mut dir = open_dir(&root).map_err(moved)?;
        for parent in parents {
            dir = open_dir_at(&dir, parent).map_err(moved)?;
        }
        // Non-blocking, so a FIFO put in the file's place cannot hang the open.
        let file = rustix::fs::openat(
            &dir,
            name.as_os_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(moved)?;
        let stat = rustix::fs::fstat(&file).map_err(|error| format!("{shown}: {error}"))?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(format!("{shown} is not a regular file"));
        }
        let bytes = u64::try_from(stat.st_size).unwrap_or(0);
        if bytes > MAX_BYTES {
            return Err(format!(
                "{shown} is {bytes} bytes, over the {MAX_BYTES} byte limit of one file"
            ));
        }
        Ok(Source {
            file: std::fs::File::from(file),
            bytes,
            shown: located.shown,
            name: name.to_string_lossy().into_owned(),
        })
    }

    /// Checks that `path` may be written and says where: nothing is created
    /// yet, so a refused download leaves no directory behind.
    fn destination(&self, path: &str) -> Result<Destination, String> {
        let located = self.locate(path)?;
        let shown = &located.shown;
        if located.read_only {
            return Err(format!(
                "{shown} cannot be written: {} is mounted read-only",
                located.shown_root
            ));
        }
        let root = canonical_root(&located)?;
        let (name, parents) = located
            .segments
            .split_last()
            .expect("a located path has a segment");
        // The parents that exist are resolved, symlinks included, and must
        // stay inside the root; the rest are created as plain directories.
        let mut existing = root.clone();
        let mut missing: Vec<OsString> = Vec::new();
        for parent in parents {
            if missing.is_empty() && existing.join(parent).symlink_metadata().is_ok() {
                existing.push(parent);
            } else {
                missing.push(parent.into());
            }
        }
        let real = std::fs::canonicalize(&existing)
            .map_err(|error| format!("{shown} cannot be written: {error}"))?;
        let mut directories = inside(&real, &root, &located)?;
        directories.extend(missing);
        let target = directories
            .iter()
            .fold(root.clone(), |dir, segment| dir.join(segment))
            .join(name);
        if target
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.is_dir())
        {
            return Err(format!("{shown} is a directory; name a file"));
        }
        Ok(Destination {
            root,
            directories,
            name: name.into(),
            shown: located.shown,
        })
    }
}

/// The part of `path` below `dir`: `Some("")` for `dir` itself, `None` when
/// `path` is not `dir` or under it on a segment boundary.
fn below<'a>(path: &'a str, dir: &str) -> Option<&'a str> {
    let rest = path.strip_prefix(dir)?;
    match rest {
        "" => Some(""),
        rest => rest.strip_prefix('/'),
    }
}

/// A path placed in its root.
struct Located {
    /// The root's directory as the sidecar sees it.
    root: PathBuf,
    /// The root as the agent names it: `/workspace` or `/mnt/<name>`.
    shown_root: String,
    /// Whether the root is read-only.
    read_only: bool,
    /// The path's segments below the root.
    segments: Vec<String>,
    /// The whole path as the agent names it.
    shown: String,
}

/// The root's real directory.
fn canonical_root(located: &Located) -> Result<PathBuf, String> {
    std::fs::canonicalize(&located.root)
        .map_err(|error| format!("{} is not available: {error}", located.shown_root))
}

/// `real`'s components below `root`, or the refusal of a path whose
/// symlinks led out of its root.
fn inside(real: &Path, root: &Path, located: &Located) -> Result<Vec<OsString>, String> {
    let relative = real.strip_prefix(root).map_err(|_| {
        format!(
            "{} leads outside {} through a symlink",
            located.shown, located.shown_root
        )
    })?;
    Ok(relative
        .components()
        .map(|component| component.as_os_str().to_owned())
        .collect())
}

/// Opens the directory `path`.
fn open_dir(path: &Path) -> rustix::io::Result<OwnedFd> {
    rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// Opens the directory `name` of `dir`, never through a symlink.
fn open_dir_at(dir: &OwnedFd, name: &OsString) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat(
        dir,
        name.as_os_str(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// A file opened for an upload.
struct Source {
    /// The open file.
    file: std::fs::File,
    /// Its size when it was opened: the request's `Content-Length`.
    bytes: u64,
    /// The path as the agent names it.
    shown: String,
    /// The file's real base name, for `{$name}`.
    name: String,
}

/// Where a download lands, checked but not yet created.
struct Destination {
    /// The root's real directory.
    root: PathBuf,
    /// The directories below the root down to the file's, created on demand.
    directories: Vec<OsString>,
    /// The file's name.
    name: OsString,
    /// The path as the agent names it.
    shown: String,
}

impl Destination {
    /// Creates the missing directories and a temporary file beside the
    /// destination, every step relative to an open directory and never
    /// through a symlink.
    fn create(&self) -> Result<Pending, String> {
        let failed =
            |error: rustix::io::Errno| format!("{} cannot be written: {error}", self.shown);
        let mut dir = open_dir(&self.root).map_err(failed)?;
        for directory in &self.directories {
            match rustix::fs::mkdirat(&dir, directory.as_os_str(), Mode::from_raw_mode(0o755)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(failed(error)),
            }
            dir = open_dir_at(&dir, directory).map_err(failed)?;
        }
        loop {
            let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
            let temporary = OsString::from(format!(
                ".daimyo-file-{}-{sequence}.tmp",
                std::process::id()
            ));
            // `EXCL` refuses a name that exists, a planted symlink included.
            match rustix::fs::openat(
                &dir,
                temporary.as_os_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o644),
            ) {
                Ok(file) => {
                    return Ok(Pending {
                        file: Some(std::fs::File::from(file)),
                        dir,
                        temporary,
                        name: self.name.clone(),
                        committed: false,
                    });
                }
                Err(rustix::io::Errno::EXIST) => continue,
                Err(error) => return Err(failed(error)),
            }
        }
    }
}

/// A download in progress: a temporary file that replaces the destination
/// in one rename, or is removed when dropped before that.
struct Pending {
    /// The temporary file, until it is handed to the writer.
    file: Option<std::fs::File>,
    /// The destination's directory.
    dir: OwnedFd,
    /// The temporary file's name in `dir`.
    temporary: OsString,
    /// The destination's name in `dir`.
    name: OsString,
    /// Whether the rename happened.
    committed: bool,
}

impl Pending {
    /// Replaces the destination with the finished temporary file.
    fn commit(mut self) -> std::io::Result<()> {
        rustix::fs::renameat(
            &self.dir,
            self.temporary.as_os_str(),
            &self.dir,
            self.name.as_os_str(),
        )?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if !self.committed {
            let _ = rustix::fs::unlinkat(&self.dir, self.temporary.as_os_str(), AtFlags::empty());
        }
    }
}

/// What one MCP request body asks of the file rules.
#[derive(Debug)]
pub enum Plan {
    /// Nothing: forward the request as it is.
    Forward,
    /// A file argument the request may not carry: answer these JSON-RPC
    /// errors, already serialized, without contacting anything.
    Refuse(Bytes),
    /// Send a file through an `http` grant instead of forwarding.
    Upload(Upload),
    /// Fetch a file through an `http` grant instead of forwarding.
    Download(Download),
}

/// A planned upload: one call's `{"$file"}` argument and its rule.
#[derive(Debug)]
pub struct Upload {
    /// The JSON-RPC id to answer.
    id: Value,
    /// The rule's upload half.
    rule: McpFileUpload,
    /// The call's arguments.
    arguments: Map<String, Value>,
    /// The path `$file` names.
    path: String,
}

/// A planned download: one call's `$out` argument and its rule.
#[derive(Debug)]
pub struct Download {
    /// The JSON-RPC id to answer.
    id: Value,
    /// The rule's download half.
    rule: McpFileDownload,
    /// The call's arguments.
    arguments: Map<String, Value>,
    /// The path `$out` names.
    path: String,
}

/// What one JSON-RPC entry asks of the file rules.
enum Entry {
    /// Not a call the rules touch.
    Plain,
    /// A file argument the call may not carry, and why.
    Invalid(String),
    /// An upload.
    Upload(Upload),
    /// A download.
    Download(Download),
}

/// Decides what `body` asks of `rules`, the grant's file rules (§9.6).
///
/// A single `tools/call` whose rule's argument is exactly `{"$file":
/// "<path>"}` is an upload, and one with a string `$out` on a tool with a
/// download rule is a download. A `$file` object anywhere else among the
/// arguments, or a `$out` no rule covers, is refused rather than forwarded:
/// the server would not understand it, and a model told nothing would
/// believe the file had moved. A batch carrying any of these is refused
/// whole. Everything else — every call that passes plain values — forwards
/// untouched.
pub fn plan(rules: &[McpFileRule], body: &[u8]) -> Plan {
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return Plan::Forward;
    };
    match &message {
        Value::Array(batch) => {
            if batch
                .iter()
                .all(|entry| matches!(classify(rules, entry), Entry::Plain))
            {
                return Plan::Forward;
            }
            let errors: Vec<Value> = batch
                .iter()
                .filter_map(|entry| entry.get("id"))
                .map(|id| {
                    rpc_error(
                        id.clone(),
                        INVALID_REQUEST,
                        "file arguments ($file, $out) are not supported in a batch; send the call on its own",
                    )
                })
                .collect();
            Plan::Refuse(serialize(&Value::Array(errors)))
        }
        entry => match classify(rules, entry) {
            Entry::Plain => Plan::Forward,
            Entry::Invalid(message) => Plan::Refuse(serialize(&rpc_error(
                entry.get("id").cloned().unwrap_or(Value::Null),
                INVALID_PARAMS,
                &message,
            ))),
            Entry::Upload(upload) => Plan::Upload(upload),
            Entry::Download(download) => Plan::Download(download),
        },
    }
}

/// Classifies one JSON-RPC entry against the rules.
fn classify(rules: &[McpFileRule], entry: &Value) -> Entry {
    if entry.get("method").and_then(Value::as_str) != Some("tools/call") {
        return Entry::Plain;
    }
    let Some(params) = entry.get("params") else {
        return Entry::Plain;
    };
    let (Some(tool), Some(arguments)) = (
        params.get("name").and_then(Value::as_str),
        params.get("arguments").and_then(Value::as_object),
    ) else {
        return Entry::Plain;
    };
    let id = entry.get("id").cloned().unwrap_or(Value::Null);
    let upload_rule = rules
        .iter()
        .filter(|rule| rule.tool == tool)
        .find_map(|rule| rule.upload.as_ref());
    let download_rule = rules
        .iter()
        .filter(|rule| rule.tool == tool)
        .find_map(|rule| rule.download.as_ref());

    let mut upload = None;
    for (key, value) in arguments {
        match file_reference(value) {
            Ok(None) => {}
            Err(message) => {
                return Entry::Invalid(format!("tool '{tool}' argument '{key}': {message}"));
            }
            Ok(Some(path)) => match upload_rule {
                Some(rule) if rule.argument == *key => upload = Some((rule, path)),
                Some(rule) => {
                    return Entry::Invalid(format!(
                        "tool '{tool}' takes a workspace file ({FILE_KEY}) only as its '{}' argument, not as '{key}'",
                        rule.argument
                    ));
                }
                None => {
                    return Entry::Invalid(format!(
                        "tool '{tool}' takes no workspace file: its '{key}' argument cannot be {{\"{FILE_KEY}\": …}}"
                    ));
                }
            },
        }
    }
    let download = match (arguments.get(OUT_KEY), download_rule) {
        (None, _) => None,
        (Some(Value::String(path)), Some(rule)) => Some((rule, path)),
        (Some(_), Some(_)) => {
            return Entry::Invalid(format!(
                "tool '{tool}': {OUT_KEY} is a string, the path to save to"
            ));
        }
        (Some(_), None) => {
            return Entry::Invalid(format!(
                "tool '{tool}' cannot save its result to a file: {OUT_KEY} is not supported for it"
            ));
        }
    };
    match (upload, download) {
        (None, None) => Entry::Plain,
        (Some(_), Some(_)) => Entry::Invalid(format!(
            "tool '{tool}': one call takes {FILE_KEY} or {OUT_KEY}, not both"
        )),
        (Some((rule, path)), None) => Entry::Upload(Upload {
            id,
            rule: rule.clone(),
            arguments: arguments.clone(),
            path: path.to_owned(),
        }),
        (None, Some((rule, path))) => Entry::Download(Download {
            id,
            rule: rule.clone(),
            arguments: arguments.clone(),
            path: path.clone(),
        }),
    }
}

/// One `http` grant as a transfer uses it.
struct Via {
    /// The grant's upstream base.
    upstream: http::Uri,
    /// The grant's path rule: the same one the http port enforces.
    rule: PathRule,
    /// The grant's name.
    name: String,
    /// The grant's credential.
    credential: Credential,
}

impl Via {
    /// The grant named `via` in the current grants file.
    fn find(grants: &GrantsFile, via: &str) -> Result<Self, String> {
        let unusable =
            || format!("the http grant '{via}' this tool's files travel through is not usable");
        grants
            .grants
            .iter()
            .find_map(|grant| match grant {
                IssuedGrant::Http {
                    name,
                    upstream,
                    path_prefixes,
                    credential,
                    ..
                } if name == via => Some((name, upstream, path_prefixes, credential)),
                _ => None,
            })
            .and_then(|(name, upstream, prefixes, credential)| {
                Some(Self {
                    upstream: upstream.as_str().parse().ok()?,
                    rule: PathRule::Http {
                        name: name.clone(),
                        prefixes: prefixes.clone(),
                    },
                    name: name.clone(),
                    credential: crate::config::grant_credential(credential.as_ref()).ok()?,
                })
            })
            .ok_or_else(unusable)
    }

    /// The upstream URL of `path`, checked against the grant's path
    /// prefixes exactly as a request to the http port is (§9.1).
    fn url(&self, path: &str) -> Result<(String, http::Uri), String> {
        let refused = || {
            format!(
                "the remote path {path} is outside what the http grant '{}' allows",
                self.name
            )
        };
        let target = self
            .rule
            .target(&format!("/{}{path}", self.name))
            .ok_or_else(refused)?;
        let uri = crate::proxy::join_upstream(&self.upstream, &target).map_err(|_| refused())?;
        Ok((target, uri))
    }
}

/// The file rules of one MCP grant with what a transfer needs to run.
pub struct Broker<'a> {
    /// The grant's file rules.
    pub rules: &'a [McpFileRule],
    /// The current grants file, where the `via` grants are found.
    pub grants: &'a GrantsFile,
    /// The streaming upstream client.
    pub client: &'a FilesClient,
    /// Where paths resolve.
    pub roots: &'a std::sync::Arc<FileRoots>,
}

impl Broker<'_> {
    /// Sends the file an upload names and answers the call (§9.6).
    ///
    /// The answer is always a JSON-RPC result: a tool result naming the
    /// path, the bytes sent, the upstream's status and its bounded answer,
    /// with `isError` when the file could not be read, the remote path is
    /// not allowed, or the upstream refused.
    pub async fn upload(&self, upload: Upload, trace: Option<HeaderValue>) -> Bytes {
        let started = Instant::now();
        let id = upload.id.clone();
        match self.run_upload(upload, trace, started).await {
            Ok(result) => tool_result(id, result, false),
            Err(error) => tool_result(id, error, true),
        }
    }

    /// The upload itself; `Err` is the content of an `isError` result.
    async fn run_upload(
        &self,
        upload: Upload,
        trace: Option<HeaderValue>,
        started: Instant,
    ) -> Result<Value, Value> {
        let rule = &upload.rule;
        let roots = std::sync::Arc::clone(self.roots);
        let path = upload.path.clone();
        let source = blocking(move || roots.open(&path)).await.map_err(failure)?;
        let via = Via::find(self.grants, &rule.via).map_err(failure)?;
        let remote = PathTemplate::parse(&rule.path)
            .and_then(|template| template.expand(&upload.arguments, &source.name))
            .map_err(failure)?;
        let (target, uri) = via.url(&remote).map_err(failure)?;
        let method = Method::from_bytes(rule.method.as_str().as_bytes()).expect("PUT or POST");

        let mut headers = http::HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        for declared in &rule.headers {
            if declared
                .unless_argument
                .as_ref()
                .is_some_and(|unless| upload.arguments.contains_key(unless))
            {
                continue;
            }
            let value = match (&declared.value, &declared.argument) {
                (Some(value), _) => value.as_str(),
                (None, Some(argument)) => {
                    match upload.arguments.get(argument).and_then(Value::as_str) {
                        Some(value) => value,
                        None => continue,
                    }
                }
                (None, None) => continue,
            };
            let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(declared.name.as_bytes()),
                HeaderValue::from_str(value),
            ) else {
                return Err(failure(format!(
                    "the value for the {} header is not a valid header value",
                    declared.name
                )));
            };
            headers.insert(name, value);
        }
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from(source.bytes));

        let stream = tokio_util::io::ReaderStream::new(tokio::io::AsyncReadExt::take(
            tokio::fs::File::from_std(source.file),
            source.bytes,
        ));
        let body = StreamBody::new(futures_util::TryStreamExt::map_ok(stream, Frame::data));
        let exchange = async {
            let response = self
                .send(
                    &via,
                    method.clone(),
                    uri,
                    headers,
                    trace,
                    body.boxed_unsync(),
                )
                .await?;
            let status = response.status();
            Ok::<_, String>((status, read_answer(response.into_body()).await))
        };
        let (status, answer) = match tokio::time::timeout(TIMEOUT, exchange).await {
            Ok(Ok(done)) => done,
            Ok(Err(error)) => {
                crate::proxy::record(&method, &target, StatusCode::BAD_GATEWAY, 0, started);
                return Err(failure(error));
            }
            Err(_) => {
                crate::proxy::record(&method, &target, StatusCode::GATEWAY_TIMEOUT, 0, started);
                return Err(failure("the upload timed out".to_owned()));
            }
        };
        crate::proxy::record(&method, &target, status, source.bytes, started);
        let mut result = json!({
            "path": source.shown,
            "bytes": source.bytes,
            "status": status.as_u16(),
        });
        if let Some(answer) = answer {
            result["response"] = answer;
        }
        if status.is_success() {
            return Ok(result);
        }
        result["error"] = Value::String(refusal(status));
        Err(result)
    }

    /// Fetches a download into the file it names and answers the call
    /// (§9.6): the path written, its bytes, SHA-256 and content type, or an
    /// `isError` result that left nothing behind.
    pub async fn download(&self, download: Download, trace: Option<HeaderValue>) -> Bytes {
        let started = Instant::now();
        let id = download.id.clone();
        match self.run_download(download, trace, started).await {
            Ok(result) => tool_result(id, result, false),
            Err(error) => tool_result(id, error, true),
        }
    }

    /// The download itself; `Err` is the content of an `isError` result.
    async fn run_download(
        &self,
        download: Download,
        trace: Option<HeaderValue>,
        started: Instant,
    ) -> Result<Value, Value> {
        let rule = &download.rule;
        let roots = std::sync::Arc::clone(self.roots);
        let path = download.path.clone();
        // Refused before any request: a path outside its root, a read-only
        // mount, a directory.
        let destination = blocking(move || roots.destination(&path))
            .await
            .map_err(failure)?;
        let via = Via::find(self.grants, &rule.via).map_err(failure)?;
        let remote = PathTemplate::parse(&rule.path)
            .and_then(|template| {
                template.expand(&download.arguments, &destination.name.to_string_lossy())
            })
            .map_err(failure)?;
        let (target, uri) = via.url(&remote).map_err(failure)?;
        let method = Method::GET;
        let shown = destination.shown.clone();

        let exchange = async {
            let body = Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed_unsync();
            let response = self
                .send(&via, Method::GET, uri, http::HeaderMap::new(), trace, body)
                .await
                .map_err(|error| (StatusCode::BAD_GATEWAY, failure(error)))?;
            let status = response.status();
            if !status.is_success() {
                let mut error = json!({
                    "path": shown,
                    "status": status.as_u16(),
                    "error": refusal(status),
                });
                if let Some(answer) = read_answer(response.into_body()).await {
                    error["response"] = answer;
                }
                return Err((status, error));
            }
            let content_type = response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let declared = response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let too_large = || {
                (
                    status,
                    failure(format!(
                        "the remote file is over the {MAX_BYTES} byte limit of one file"
                    )),
                )
            };
            if declared.is_some_and(|length| length > MAX_BYTES) {
                return Err(too_large());
            }
            let pending = blocking(move || destination.create())
                .await
                .map_err(|error| (status, failure(error)))?;
            let (bytes, sha256) =
                save(response.into_body(), pending)
                    .await
                    .map_err(|error| match error {
                        SaveError::TooLarge => too_large(),
                        SaveError::Failed(error) => (
                            status,
                            failure(format!("{shown} could not be written: {error}")),
                        ),
                    })?;
            let mut result = json!({ "path": shown, "bytes": bytes, "sha256": sha256 });
            if let Some(content_type) = content_type {
                result["contentType"] = Value::String(content_type);
            }
            Ok((status, bytes, result))
        };
        match tokio::time::timeout(TIMEOUT, exchange).await {
            Ok(Ok((status, bytes, result))) => {
                crate::proxy::record(&method, &target, status, bytes, started);
                Ok(result)
            }
            Ok(Err((status, error))) => {
                crate::proxy::record(&method, &target, status, 0, started);
                Err(error)
            }
            Err(_) => {
                crate::proxy::record(&method, &target, StatusCode::GATEWAY_TIMEOUT, 0, started);
                Err(failure("the download timed out".to_owned()))
            }
        }
    }

    /// Sends one request through `via` with its credential. Header values
    /// are never logged; a redirect is returned as it is, never followed.
    async fn send(
        &self,
        via: &Via,
        method: Method,
        uri: http::Uri,
        mut headers: http::HeaderMap,
        trace: Option<HeaderValue>,
        body: FileBody,
    ) -> Result<http::Response<Incoming>, String> {
        if let Some(trace) = trace {
            headers.insert(HeaderName::from_static("traceparent"), trace);
        }
        via.credential.apply(&mut headers);
        let mut request = Request::new(body);
        *request.method_mut() = method;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        self.client.request(request).await.map_err(|error| {
            tracing::debug!(error = %error, grant = %via.name, "a file transfer's upstream request failed");
            format!(
                "the upstream of the http grant '{}' could not be reached",
                via.name
            )
        })
    }
}

/// Why a download's body was not saved.
enum SaveError {
    /// The body passed [`MAX_BYTES`].
    TooLarge,
    /// The body or the file failed.
    Failed(String),
}

/// Streams `body` into the pending file and commits it, returning the bytes
/// written and their SHA-256. Any failure drops `pending`, which removes
/// the temporary file: the destination is replaced whole or not at all.
async fn save(mut body: Incoming, mut pending: Pending) -> Result<(u64, String), SaveError> {
    use tokio::io::AsyncWriteExt;
    let failed = |error: &dyn std::fmt::Display| SaveError::Failed(error.to_string());
    let mut file =
        tokio::fs::File::from_std(pending.file.take().expect("a pending file is written once"));
    let mut digest = Sha256::new();
    let mut bytes: u64 = 0;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| failed(&error))?;
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        bytes += chunk.len() as u64;
        if bytes > MAX_BYTES {
            return Err(SaveError::TooLarge);
        }
        digest.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|error| failed(&error))?;
    }
    file.flush().await.map_err(|error| failed(&error))?;
    drop(file);
    // A synchronous rename has no cancellation point that could commit
    // after the transfer's timeout.
    pending.commit().map_err(|error| failed(&error))?;
    Ok((bytes, hex::encode(digest.finalize())))
}

/// Runs blocking filesystem work off the proxy's thread: a slow mount must
/// not stall every other proxied request.
async fn blocking<T, F>(work: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, String> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|_| Err("the file could not be opened".to_owned()))
}

/// The upstream's answer, bounded to [`RESPONSE_LIMIT`]: JSON when it is
/// JSON, else text; `None` when it is empty.
async fn read_answer(mut body: Incoming) -> Option<Value> {
    let mut bytes = Vec::new();
    let mut truncated = false;
    while let Some(Ok(frame)) = body.frame().await {
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        let room = RESPONSE_LIMIT - bytes.len();
        if chunk.len() > room {
            bytes.extend_from_slice(&chunk[..room]);
            truncated = true;
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return None;
    }
    if !truncated && let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
        return Some(value);
    }
    let mut text = String::from_utf8_lossy(&bytes).trim().to_owned();
    if truncated {
        text.push_str(" …");
    }
    Some(Value::String(text))
}

/// What an upstream's refusal means, in plain words. 412 and 409 are how
/// WebDAV says a conditional write met an existing file and that the
/// parent folder is missing.
fn refusal(status: StatusCode) -> String {
    match status.as_u16() {
        412 => "the remote file already exists and the call did not ask to replace it, or it \
                changed since the version the call named (412 Precondition Failed); nothing was \
                written"
            .to_owned(),
        409 => "the remote parent folder does not exist (409 Conflict); create it first".to_owned(),
        404 => "the remote file or folder does not exist (404 Not Found)".to_owned(),
        300..=399 => format!("the upstream redirected ({status}), which is not followed"),
        _ => format!("the upstream refused the request ({status})"),
    }
}

/// The content of an `isError` result for a transfer that never got an
/// upstream status.
fn failure(message: String) -> Value {
    json!({ "error": message })
}

/// One JSON-RPC answer carrying a tool result whose single text block is
/// `content` as compact JSON.
fn tool_result(id: Value, content: Value, is_error: bool) -> Bytes {
    serialize(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": content.to_string() }],
            "isError": is_error,
        },
    }))
}

/// One JSON-RPC error object.
fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

/// A JSON value as response bytes.
fn serialize(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("a JSON value serializes"))
}

/// The JSON Schema of a file argument: `{"$file": "<path>"}`.
fn file_schema() -> Value {
    json!({
        "type": "object",
        "properties": { FILE_KEY: { "type": "string" } },
        "required": [FILE_KEY],
        "additionalProperties": false,
    })
}

/// What a tool's upload argument says of the convention in `tools/list`.
const FILE_HINT: &str = "or a workspace file, passed as {\"$file\": \"<path>\"}: its bytes are sent directly and never pass through the model";

/// What a tool's `$out` property says in `tools/list`.
const OUT_HINT: &str =
    "save the file's exact bytes to this workspace path instead of returning its content";

/// Advertises the convention on one `tools/list` entry (§9.6), returning
/// whether the entry changed.
///
/// The upload argument's schema becomes `anyOf` of what the server declared
/// and the `{"$file"}` object, and a tool with a download rule gains an
/// optional string property `$out`, so a model or a CLI reading the list
/// learns what the sidecar accepts. A tool already carrying either is left
/// as it is.
pub fn advertise(rules: &[McpFileRule], tool: &mut Value) -> bool {
    let Some(name) = tool.get("name").and_then(Value::as_str).map(str::to_owned) else {
        return false;
    };
    let mut changed = false;
    for rule in rules.iter().filter(|rule| rule.tool == name) {
        if rule.upload.is_none() && rule.download.is_none() {
            continue;
        }
        let Some(tool) = tool.as_object_mut() else {
            return false;
        };
        let schema = tool
            .entry("inputSchema")
            .or_insert_with(|| json!({ "type": "object" }));
        let Some(schema) = schema.as_object_mut() else {
            continue;
        };
        let properties = schema
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()));
        let Some(properties) = properties.as_object_mut() else {
            continue;
        };
        if let Some(upload) = &rule.upload {
            let declared = properties.remove(&upload.argument);
            let already = declared.as_ref().is_some_and(|declared| {
                declared
                    .get("anyOf")
                    .and_then(Value::as_array)
                    .is_some_and(|options| options.contains(&file_schema()))
            });
            let advertised = match declared {
                Some(declared) if already => declared,
                Some(declared) => {
                    changed = true;
                    let description = match declared.get("description").and_then(Value::as_str) {
                        Some(description) => format!("{description} — {FILE_HINT}"),
                        None => FILE_HINT.to_owned(),
                    };
                    json!({ "anyOf": [declared, file_schema()], "description": description })
                }
                None => {
                    changed = true;
                    let mut schema = file_schema();
                    schema["description"] =
                        Value::String(FILE_HINT.trim_start_matches("or ").to_owned());
                    schema
                }
            };
            properties.insert(upload.argument.clone(), advertised);
        }
        if rule.download.is_some() && !properties.contains_key(OUT_KEY) {
            changed = true;
            properties.insert(
                OUT_KEY.to_owned(),
                json!({ "type": "string", "description": OUT_HINT }),
            );
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A temporary directory removed on drop.
    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("daimyo-files-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A workspace, a read-only mount `media` and a writable mount `out`.
    fn roots() -> (TestDir, FileRoots) {
        let dir = TestDir::new();
        for name in ["workspace", "media", "out", "secret"] {
            std::fs::create_dir_all(dir.0.join(name)).unwrap();
        }
        let roots = FileRoots::new(
            Some(dir.0.join("workspace")),
            vec![
                MountRoot {
                    name: "media".to_owned(),
                    dir: dir.0.join("media"),
                    read_only: true,
                },
                MountRoot {
                    name: "out".to_owned(),
                    dir: dir.0.join("out"),
                    read_only: false,
                },
            ],
        );
        (dir, roots)
    }

    fn read(source: Source) -> Vec<u8> {
        use std::io::Read;
        let mut bytes = Vec::new();
        let mut file = source.file;
        file.read_to_end(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn a_workspace_path_opens_relative_or_absolute() {
        let (dir, roots) = roots();
        std::fs::create_dir_all(dir.0.join("workspace/out")).unwrap();
        std::fs::write(dir.0.join("workspace/out/report.pdf"), b"pdf").unwrap();
        for path in [
            "out/report.pdf",
            "/workspace/out/report.pdf",
            "./out//report.pdf",
        ] {
            let source = roots.open(path).unwrap();
            assert_eq!(source.shown, "/workspace/out/report.pdf", "{path}");
            assert_eq!(source.bytes, 3);
            assert_eq!(source.name, "report.pdf");
            assert_eq!(read(source), b"pdf");
        }
    }

    #[test]
    fn traversal_other_roots_and_non_files_are_refused() {
        let (dir, roots) = roots();
        std::fs::write(dir.0.join("secret/grants.json"), b"token").unwrap();
        std::fs::create_dir_all(dir.0.join("workspace/sub")).unwrap();
        for (path, why) in [
            ("../secret/grants.json", ".."),
            ("/workspace/../secret/grants.json", ".."),
            ("sub/../../secret/grants.json", ".."),
            ("/grants/grants.json", "outside"),
            ("/etc/passwd", "outside"),
            ("/workspacex/a", "outside"),
            ("/workspace", "directory"),
            ("sub", "not a regular file"),
            ("missing.txt", "no such file"),
            ("", "empty"),
        ] {
            let error = roots.open(path).err().unwrap_or_else(|| panic!("{path}"));
            assert!(error.contains(why), "{path}: {error}");
        }
    }

    #[test]
    fn a_symlink_is_followed_inside_its_root_and_refused_when_it_leaves() {
        let (dir, roots) = roots();
        let workspace = dir.0.join("workspace");
        std::fs::write(workspace.join("real.txt"), b"inside").unwrap();
        std::fs::write(dir.0.join("secret/grants.json"), b"token").unwrap();
        std::fs::write(dir.0.join("media/film.mkv"), b"film").unwrap();
        std::os::unix::fs::symlink("real.txt", workspace.join("alias.txt")).unwrap();
        std::os::unix::fs::symlink(dir.0.join("secret"), workspace.join("escape")).unwrap();
        std::os::unix::fs::symlink(
            dir.0.join("secret/grants.json"),
            workspace.join("grants.json"),
        )
        .unwrap();
        std::os::unix::fs::symlink(dir.0.join("media"), workspace.join("media")).unwrap();

        assert_eq!(read(roots.open("alias.txt").unwrap()), b"inside");
        for path in ["escape/grants.json", "grants.json", "media/film.mkv"] {
            let error = roots.open(path).err().unwrap_or_else(|| panic!("{path}"));
            assert!(error.contains("through a symlink"), "{path}: {error}");
        }
        // The same file named in its own root is readable.
        assert_eq!(read(roots.open("/mnt/media/film.mkv").unwrap()), b"film");
    }

    #[test]
    fn a_mount_path_resolves_in_that_mount_only() {
        let (dir, roots) = roots();
        std::fs::write(dir.0.join("media/film.mkv"), b"film").unwrap();
        let source = roots.open("/mnt/media/film.mkv").unwrap();
        assert_eq!(source.shown, "/mnt/media/film.mkv");
        let unknown = roots.open("/mnt/other/film.mkv").err().unwrap();
        assert!(unknown.contains("no mount named \"other\""), "{unknown}");
        assert!(unknown.contains("media, out"), "{unknown}");
        assert!(roots.open("/mnt/media/../out/x").is_err());
        assert!(roots.open("/mnt").is_err());
    }

    #[test]
    fn a_destination_is_written_through_a_temporary_file() {
        let (dir, roots) = roots();
        let destination = roots.destination("inputs/a/b/file.bin").unwrap();
        assert_eq!(destination.shown, "/workspace/inputs/a/b/file.bin");
        assert!(
            !dir.0.join("workspace/inputs").exists(),
            "nothing is created before the transfer"
        );
        let mut pending = destination.create().unwrap();
        use std::io::Write;
        pending.file.take().unwrap().write_all(b"bytes").unwrap();
        let folder = dir.0.join("workspace/inputs/a/b");
        assert!(!folder.join("file.bin").exists());
        pending.commit().unwrap();
        assert_eq!(std::fs::read(folder.join("file.bin")).unwrap(), b"bytes");
        assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 1);

        // Dropped before the rename, the temporary file is gone.
        let pending = roots.destination("inputs/a/b/other.bin").unwrap().create();
        drop(pending.unwrap());
        assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 1);
    }

    #[test]
    fn a_destination_outside_its_root_or_read_only_is_refused() {
        let (dir, roots) = roots();
        let workspace = dir.0.join("workspace");
        std::fs::create_dir_all(workspace.join("folder")).unwrap();
        std::os::unix::fs::symlink(dir.0.join("secret"), workspace.join("escape")).unwrap();
        std::os::unix::fs::symlink(dir.0.join("out"), workspace.join("out")).unwrap();
        for (path, why) in [
            ("../secret/x", ".."),
            ("/grants/x", "outside"),
            ("escape/x", "through a symlink"),
            ("escape/new/x", "through a symlink"),
            ("out/x", "through a symlink"),
            ("folder", "is a directory"),
            ("/mnt/media/x", "mounted read-only"),
            ("/mnt/other/x", "no mount named"),
        ] {
            let error = roots
                .destination(path)
                .err()
                .unwrap_or_else(|| panic!("{path}"));
            assert!(error.contains(why), "{path}: {error}");
        }
        assert!(
            std::fs::read_dir(dir.0.join("secret"))
                .unwrap()
                .next()
                .is_none()
        );
        // A writable mount takes the file.
        let pending = roots
            .destination("/mnt/out/new/x")
            .unwrap()
            .create()
            .unwrap();
        pending.commit().unwrap();
        assert!(dir.0.join("out/new/x").exists());
    }

    #[test]
    fn a_pod_without_the_workspace_alias_still_reaches_its_mounts() {
        let (dir, with) = roots();
        std::fs::write(dir.0.join("media/film.mkv"), b"film").unwrap();
        for workspace in [None, Some(dir.0.join("absent"))] {
            let roots = FileRoots::new(workspace, with.mounts.clone());
            let error = roots.open("report.pdf").err().unwrap();
            assert!(error.contains("no writable view of /workspace"), "{error}");
            assert!(roots.destination("/workspace/a").is_err());
            assert!(roots.open("/mnt/media/film.mkv").is_ok());
        }
    }

    fn rules() -> Vec<McpFileRule> {
        serde_json::from_value(json!([
            {"tool": "write_file", "upload": {
                "argument": "content", "via": "files", "path": "/dav/{path}"}},
            {"tool": "read_file", "download": {"via": "files", "path": "/dav/{path}"}},
        ]))
        .unwrap()
    }

    fn call(tool: &str, arguments: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        }))
        .unwrap()
    }

    fn refused(plan: Plan) -> Value {
        match plan {
            Plan::Refuse(bytes) => serde_json::from_slice(&bytes).unwrap(),
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn plain_calls_forward_and_file_arguments_are_planned() {
        let rules = rules();
        for body in [
            call("write_file", json!({"path": "a.txt", "content": "text"})),
            call("read_file", json!({"path": "a.txt"})),
            call("other", json!({"x": {"file": 1}})),
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_vec(),
            b"not json".to_vec(),
        ] {
            assert!(matches!(plan(&rules, &body), Plan::Forward));
        }
        match plan(
            &rules,
            &call(
                "write_file",
                json!({"path": "a.pdf", "content": {"$file": "out/a.pdf"}}),
            ),
        ) {
            Plan::Upload(upload) => {
                assert_eq!(upload.path, "out/a.pdf");
                assert_eq!(upload.id, json!(7));
            }
            other => panic!("expected an upload, got {other:?}"),
        }
        match plan(
            &rules,
            &call(
                "read_file",
                json!({"path": "a.pdf", "$out": "inputs/a.pdf"}),
            ),
        ) {
            Plan::Download(download) => assert_eq!(download.path, "inputs/a.pdf"),
            other => panic!("expected a download, got {other:?}"),
        }
    }

    #[test]
    fn a_file_argument_no_rule_names_is_refused() {
        let rules = rules();
        for (body, why) in [
            (
                call(
                    "write_file",
                    json!({"path": {"$file": "a"}, "content": "x"}),
                ),
                "only as its 'content' argument",
            ),
            (
                call("other", json!({"data": {"$file": "a"}})),
                "takes no workspace file",
            ),
            (
                call("read_file", json!({"path": {"$file": "a"}})),
                "takes no workspace file",
            ),
            (
                call("write_file", json!({"content": {"$file": "a", "x": 1}})),
                "exactly",
            ),
            (
                call("write_file", json!({"content": "x", "$out": "a"})),
                "$out is not supported",
            ),
            (call("read_file", json!({"$out": 3})), "$out is a string"),
        ] {
            let answer = refused(plan(&rules, &body));
            assert_eq!(answer["id"], json!(7));
            assert_eq!(answer["error"]["code"], json!(INVALID_PARAMS));
            let message = answer["error"]["message"].as_str().unwrap();
            assert!(message.contains(why), "{message}");
        }
    }

    #[test]
    fn a_batch_with_a_file_argument_is_refused_whole() {
        let rules = rules();
        let plain: Value =
            serde_json::from_slice(&call("read_file", json!({"path": "a"}))).unwrap();
        let mut upload: Value = serde_json::from_slice(&call(
            "write_file",
            json!({"path": "a", "content": {"$file": "a"}}),
        ))
        .unwrap();
        upload["id"] = json!(8);
        let batch = serde_json::to_vec(&json!([plain.clone(), upload])).unwrap();
        let answers = refused(plan(&rules, &batch));
        let answers = answers.as_array().unwrap();
        assert_eq!(answers.len(), 2);
        for (answer, id) in answers.iter().zip([7, 8]) {
            assert_eq!(answer["id"], json!(id));
            assert_eq!(answer["error"]["code"], json!(INVALID_REQUEST));
            assert!(
                answer["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("not supported in a batch")
            );
        }
        let plain_batch = serde_json::to_vec(&json!([plain.clone(), plain])).unwrap();
        assert!(matches!(plan(&rules, &plain_batch), Plan::Forward));
    }

    #[test]
    fn the_convention_is_advertised_once_on_the_tools_with_rules() {
        let rules = rules();
        let mut write = json!({"name": "write_file", "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "content": {"type": "string", "description": "The text to write"},
            },
            "required": ["path", "content"],
        }});
        assert!(advertise(&rules, &mut write));
        let content = &write["inputSchema"]["properties"]["content"];
        assert_eq!(
            content["anyOf"],
            json!([
                {"type": "string", "description": "The text to write"},
                {"type": "object", "properties": {"$file": {"type": "string"}},
                 "required": ["$file"], "additionalProperties": false},
            ])
        );
        let description = content["description"].as_str().unwrap();
        assert!(description.starts_with("The text to write — or a workspace file"));
        assert_eq!(write["inputSchema"]["required"], json!(["path", "content"]));
        assert!(!advertise(&rules, &mut write), "advertised once");

        let mut read = json!({"name": "read_file"});
        assert!(advertise(&rules, &mut read));
        assert_eq!(
            read["inputSchema"]["properties"]["$out"],
            json!({"type": "string", "description": OUT_HINT})
        );
        assert!(!advertise(&rules, &mut read));

        let mut other = json!({"name": "other", "inputSchema": {"type": "object"}});
        assert!(!advertise(&rules, &mut other));
        assert_eq!(
            other,
            json!({"name": "other", "inputSchema": {"type": "object"}})
        );
    }
}
