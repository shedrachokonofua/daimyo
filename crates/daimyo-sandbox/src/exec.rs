//! Exec over `pods/exec`: command, files and archives (S3, S4).

use std::pin::Pin;

use bytes::Bytes;
use futures::Stream;
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Status;
use kube::Api;
use kube::api::{AttachParams, AttachedProcess};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{Result, SandboxError};
use crate::manifest::{CONTAINER, NIX_BIN_ENV};
use crate::path::{self, WORKSPACE};
use crate::service::{ExecEvent, ExecRequest};

/// A boxed, `Send` stream of `T`.
pub type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

/// Bytes read from a guest stream per chunk.
const READ_CHUNK: usize = 16 * 1024;

/// The sandbox pod an exec attaches to.
#[derive(Clone, Copy)]
pub struct Target<'a> {
    /// The pods of the org's tasks namespace.
    pub pods: &'a Api<Pod>,
    /// The sandbox id, named in failure logs.
    pub sandbox: &'a str,
    /// The sandbox's pod.
    pub pod: &'a str,
    /// The container to exec in: `sandbox` for a sandbox pod, `agent`
    /// for a session pod (§11a).
    pub container: &'a str,
}

impl Target<'_> {
    /// Opens `command` in the sandbox container, logging a failed attach.
    async fn attach<I, T>(&self, site: &Site, command: I, stdin: bool) -> Result<AttachedProcess>
    where
        I: IntoIterator<Item = T> + std::fmt::Debug,
        T: Into<String>,
    {
        self.pods
            .exec(self.pod, command, &attach_params_in(stdin, self.container))
            .await
            .map_err(|err| site.fail(err.into()))
    }

    /// The diagnostics of `op` on this sandbox, owned so a stream can keep them.
    fn site(&self, op: &'static str) -> Site {
        Site {
            sandbox: self.sandbox.to_owned(),
            pod: self.pod.to_owned(),
            op,
        }
    }
}

/// Where an exec failure happened: sandbox, pod and operation.
struct Site {
    sandbox: String,
    pod: String,
    op: &'static str,
}

impl Site {
    /// Logs `err` with its whole source chain and hands it back.
    fn fail(&self, err: SandboxError) -> SandboxError {
        tracing::warn!(
            sandbox = %self.sandbox,
            pod = %self.pod,
            container = CONTAINER,
            op = self.op,
            error = %crate::error::chain(&err),
            "sandbox exec failed"
        );
        err
    }
}

/// Runs `req` in the sandbox and returns the stream of its output events (S3).
///
/// `hidden_env` (server-minted credentials such as the git proxy token,
/// §10.3) never reaches the exec's argv, which `/proc/<pid>/cmdline` and the
/// Kubernetes API audit log both record: the guest shell reads each value
/// from the first lines of stdin ([`ExecCommand`]) before the caller's own
/// stdin, if any, follows. The command is killed once `timeout` elapses,
/// which the caller has already clamped to the sandbox's remaining TTL.
pub async fn exec(
    target: Target<'_>,
    req: &ExecRequest,
    hidden_env: &[(String, String)],
    stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    timeout: std::time::Duration,
) -> Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>> {
    let keep_stdin_open = !hidden_env.is_empty() && stdin.is_none();
    exec_inner(target, req, hidden_env, stdin, keep_stdin_open, timeout).await
}

/// Runs `req` with exactly `input` on its stdin.
///
/// The command never depends on the end of the Kubernetes exec stdin: the
/// guest shell reads `input.len()` bytes and closes the command's stdin
/// itself, and the exec stdin stays open until stdout and stderr have
/// drained. Kata Containers loses either the end of an exec's stdin or every
/// byte of stdout past the first 32 KiB once that stdin is closed.
pub async fn exec_framed(
    target: Target<'_>,
    req: &ExecRequest,
    hidden_env: &[(String, String)],
    input: Bytes,
    timeout: std::time::Duration,
) -> Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>> {
    let req = ExecRequest {
        command: framed_argv(req.command.clone(), input.len()),
        ..req.clone()
    };
    let stdin = Box::pin(futures::stream::iter([Ok(input)]));
    exec_inner(target, &req, hidden_env, Some(stdin), true, timeout).await
}

/// Wraps `argv` so that it reads `len` bytes of the exec's stdin and then
/// sees the end of its own.
pub(crate) fn framed_argv(argv: Vec<String>, len: usize) -> Vec<String> {
    wrap_argv(
        "n=$1; shift; head -c \"$n\" | \"$@\"",
        len.to_string(),
        argv,
    )
}

/// Wraps `argv` so that the guest itself ends it after `limit`. Aborting an
/// exec leaves its process running in the container, so a helper nobody
/// waits for any more would otherwise stay there blocked.
pub(crate) fn bounded_argv(argv: Vec<String>, limit: std::time::Duration) -> Vec<String> {
    wrap_argv(
        "t=$1; shift; command -v timeout >/dev/null 2>&1 && exec timeout -k 5 \"$t\" \"$@\"; \
         exec \"$@\"",
        limit.as_secs().max(1).to_string(),
        argv,
    )
}

/// `sh -c script _ first argv…`.
pub(crate) fn wrap_argv(script: &str, first: String, argv: Vec<String>) -> Vec<String> {
    let mut wrapped = vec![
        "sh".to_owned(),
        "-c".to_owned(),
        script.to_owned(),
        "_".to_owned(),
        first,
    ];
    wrapped.extend(argv);
    wrapped
}

/// [`exec`] and [`exec_framed`]; with `keep_stdin_open` the exec's stdin
/// stays open until its output has drained.
async fn exec_inner(
    target: Target<'_>,
    req: &ExecRequest,
    hidden_env: &[(String, String)],
    stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    keep_stdin_open: bool,
    timeout: std::time::Duration,
) -> Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>> {
    if req.command.is_empty() {
        return Err(SandboxError::Invalid {
            detail: "command is empty".to_owned(),
        });
    }
    let ExecCommand {
        mut argv,
        stdin_prelude,
    } = exec_command(req, hidden_env)?;
    // When `hidden_env` is the only reason we attach stdin, close the guest's
    // stdin with `</dev/null` after the `read` prelude and keep the Kubernetes
    // exec stdin stream open until stdout/stderr finish draining: closing exec
    // stdin early triggers a Kata Containers stream half-close bug that
    // truncates stdout at 32 KiB.
    if keep_stdin_open
        && stdin.is_none()
        && let Some(script) = argv.get_mut(2)
    {
        script.push_str(" </dev/null");
    }
    let stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>> =
        match (stdin_prelude, stdin) {
            (None, stdin) => stdin,
            (Some(prelude), None) => Some(Box::pin(futures::stream::iter([Ok(prelude)]))),
            (Some(prelude), Some(rest)) => {
                use futures::StreamExt;
                Some(Box::pin(futures::stream::iter([Ok(prelude)]).chain(rest)))
            }
        };
    let site = target.site("exec");
    let attached = target.attach(&site, argv, stdin.is_some()).await?;
    Ok(Box::pin(drive(
        site,
        attached,
        stdin,
        keep_stdin_open,
        timeout,
    )))
}

/// What an exec sends the pod: the argv `pods/exec` carries (and the API
/// server audits) and the bytes written to the command's stdin ahead of the
/// caller's own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecCommand {
    /// The `sh -c` command vector; never holds a hidden value.
    pub argv: Vec<String>,
    /// One line per hidden variable, in order, when there are any.
    pub stdin_prelude: Option<Bytes>,
}

/// Builds the command for `req`, carrying `hidden_env` on stdin instead of
/// argv: the guest script runs `IFS= read -r NAME && export NAME` for each
/// hidden variable after the caller's `export`, so a hidden variable wins
/// over a caller's of the same name. `read` consumes exactly one line of a
/// pipe, leaving the rest of stdin to the command.
///
/// A hidden name must be a shell identifier and a value must not hold a
/// newline; either is refused as `Invalid`.
pub fn exec_command(req: &ExecRequest, hidden_env: &[(String, String)]) -> Result<ExecCommand> {
    let mut prelude = Vec::new();
    let mut names = Vec::with_capacity(hidden_env.len());
    for (name, value) in hidden_env {
        let identifier = name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !identifier {
            return Err(SandboxError::Invalid {
                detail: format!("hidden exec variable {name:?} is not a shell identifier"),
            });
        }
        if value.contains(['\n', '\r', '\0']) {
            return Err(SandboxError::Invalid {
                detail: format!("hidden exec variable {name} holds a line break"),
            });
        }
        prelude.extend_from_slice(value.as_bytes());
        prelude.push(b'\n');
        names.push(name.as_str());
    }
    Ok(ExecCommand {
        argv: build_command(req, &names),
        stdin_prelude: (!names.is_empty()).then(|| Bytes::from(prelude)),
    })
}

/// Copies one file out of the sandbox (S4).
pub async fn read_file(
    target: Target<'_>,
    relative: &str,
) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
    let site = target.site("read_file");
    let guest = path::guest_path(relative);
    preflight(target, &site, &guest, relative, Expect::File).await?;
    let attached = target.attach(&site, ["cat", "--", &guest], false).await?;
    Ok(Box::pin(collect_stdout(site, attached)))
}

/// Writes one file into the sandbox through `tee` (S4).
///
/// Missing parent directories are created, so a caller may write
/// `notes/hello.txt` into a fresh workspace. `tee`'s own stdout is discarded:
/// the stream we hand it is stdin only, and a guest echoing the contents back
/// would fill the pipe and deadlock.
pub async fn write_file(
    target: Target<'_>,
    relative: &str,
    contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
) -> Result<()> {
    let guest = path::guest_path(relative);
    let script = format!(
        "mkdir -p -- {} && tee -- {} >/dev/null",
        shell_quote(&path::parent(&guest)),
        shell_quote(&guest)
    );
    let site = target.site("write_file");
    let attached = target.attach(&site, ["sh", "-c", &script], true).await?;
    pipe_stdin(attached, contents, ExitFailure::Unavailable)
        .await
        .map_err(|err| site.fail(err))
}

/// Streams a tar archive of `relative` (or the whole workspace) out (S4).
///
/// Members are relative to that directory, so what `put_archive` wrote comes
/// back in the same shape it went in.
pub async fn get_archive(
    target: Target<'_>,
    relative: Option<&str>,
) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
    let dir = match relative {
        Some(relative) => path::guest_path(relative),
        None => WORKSPACE.to_owned(),
    };
    let site = target.site("get_archive");
    if let Some(relative) = relative {
        preflight(target, &site, &dir, relative, Expect::Directory).await?;
    }
    let attached = target
        .attach(&site, ["tar", "-c", "-C", &dir, "."], false)
        .await?;
    Ok(Box::pin(collect_stdout(site, attached)))
}

/// Extracts a tar archive into `relative` (or the workspace root) (S4).
///
/// `tar` exiting non-zero means the caller's bytes did not extract (not a tar,
/// truncated, or a target that is not a directory), so that is `invalid-input`
/// rather than an unavailable sandbox.
pub async fn put_archive(
    target: Target<'_>,
    relative: Option<&str>,
    archive: BoxStream<std::result::Result<Bytes, SandboxError>>,
) -> Result<()> {
    let dir = match relative {
        Some(relative) => path::guest_path(relative),
        None => WORKSPACE.to_owned(),
    };
    let script = format!(
        "mkdir -p -- {} && tar -x -C {}",
        shell_quote(&dir),
        shell_quote(&dir)
    );
    let site = target.site("put_archive");
    let attached = target.attach(&site, ["sh", "-c", &script], true).await?;
    pipe_stdin(attached, archive, ExitFailure::InvalidInput)
        .await
        .map_err(|err| site.fail(err))
}

/// The command as the guest runs it: put a Nix sandbox's `nix` on the image's
/// own `PATH` (a no-op elsewhere: [`NIX_BIN_ENV`] is unset), `cd` into the
/// requested directory, export the requested environment, read and export
/// each of `hidden` from a stdin line, then `exec` the caller's argv so the
/// exit code is the command's own.
fn build_command(req: &ExecRequest, hidden: &[&str]) -> Vec<String> {
    let mut script = format!("PATH=\"$PATH${{{NIX_BIN_ENV}:+:${NIX_BIN_ENV}}}\" && ");
    if let Some(cwd) = &req.cwd {
        script.push_str("cd -- ");
        script.push_str(&shell_quote(&path::guest_path(cwd)));
        script.push_str(" && ");
    }
    if !req.env.is_empty() {
        script.push_str("export");
        for (name, value) in &req.env {
            script.push(' ');
            script.push_str(&shell_quote(&format!("{name}={value}")));
        }
        script.push_str(" && ");
    }
    for name in hidden {
        // `name` is a checked identifier: nothing here needs quoting.
        script.push_str("IFS= read -r ");
        script.push_str(name);
        script.push_str(" && export ");
        script.push_str(name);
        script.push_str(" && ");
    }
    script.push_str("exec");
    for arg in &req.command {
        script.push(' ');
        script.push_str(&shell_quote(arg));
    }
    vec!["sh".to_owned(), "-c".to_owned(), script]
}

/// Single-quotes `value` for a POSIX shell.
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
fn attach_params(stdin: bool) -> AttachParams {
    attach_params_in(stdin, crate::manifest::CONTAINER)
}

/// Attach parameters naming `container`.
fn attach_params_in(stdin: bool, container: &str) -> AttachParams {
    AttachParams {
        container: Some(container.to_owned()),
        stdin,
        stdout: true,
        stderr: true,
        tty: false,
        ..AttachParams::default()
    }
}

/// Forwards `stdin`, drains both outputs into events and finishes with the exit
/// event, killing the command when `timeout` elapses (S3).
fn drive(
    site: Site,
    mut attached: AttachedProcess,
    stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    keep_stdin_open: bool,
    timeout: std::time::Duration,
) -> impl Stream<Item = std::result::Result<ExecEvent, SandboxError>> {
    async_stream::stream! {
        let mut stdout = attached.stdout();
        let mut stderr = attached.stderr();
        let status = attached.take_status();
        let deadline = tokio::time::Instant::now() + timeout;

        // The writer is owned by the task so it outlives this generator.
        let mut stdin_task = match (stdin, attached.stdin()) {
            (Some(contents), Some(mut writer)) => Some(tokio::spawn(async move {
                write_all(&mut writer, contents, keep_stdin_open).await
            })),
            _ => None,
        };

        let mut stdout_buf = vec![0u8; READ_CHUNK];
        let mut stderr_buf = vec![0u8; READ_CHUNK];
        let mut stdout_open = stdout.is_some();
        let mut stderr_open = stderr.is_some();
        let mut timed_out = false;

        loop {
            if !stdout_open && !stderr_open {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                timed_out = true;
                attached.abort();
                break;
            }
            tokio::select! {
                biased;
                read = read_some(stdout.as_mut(), &mut stdout_buf), if stdout_open => {
                    match read {
                        Ok(0) => stdout_open = false,
                        Ok(n) => yield Ok(chunk_event(true, &stdout_buf[..n])),
                        Err(err) => {
                            yield Err(site.fail(SandboxError::Exec(err.to_string())));
                            return;
                        }
                    }
                }
                read = read_some(stderr.as_mut(), &mut stderr_buf), if stderr_open => {
                    match read {
                        Ok(0) => stderr_open = false,
                        Ok(n) => yield Ok(chunk_event(false, &stderr_buf[..n])),
                        Err(err) => {
                            yield Err(site.fail(SandboxError::Exec(err.to_string())));
                            return;
                        }
                    }
                }
                () = tokio::time::sleep(remaining) => {
                    timed_out = true;
                    attached.abort();
                    break;
                }
            }
        }
        if let Some(task) = stdin_task.take() {
            task.abort();
        }
        let exit_code = match status {
            Some(status) if !timed_out => exit_code_of(status.await.as_ref()),
            _ => None,
        };
        yield Ok(ExecEvent::Exit { exit_code, timed_out });
    }
}

/// Whether a listing entry is a file or a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// A symbolic link; its target is on the entry.
    Symlink,
}

/// One entry of a pod workspace listing.
#[derive(Clone, Debug, PartialEq)]
pub struct ListingEntry {
    /// Workspace-relative path.
    pub path: String,
    /// File or directory.
    pub kind: EntryKind,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time, when the guest reported one.
    pub modified: Option<chrono::DateTime<chrono::Utc>>,
    /// The link target, for a symlink.
    pub target: Option<String>,
}

/// Lists 'relative' (or the workspace root) of the pod: direct children, or
/// the whole subtree when 'recursive'.
///
/// Runs 'find -printf' in the guest and streams its NUL-separated records;
/// ['parse_listing'] turns them into entries. A missing directory is a 404
/// and a file in its place a 422, via the same preflight as a file read.
pub async fn list(
    target: Target<'_>,
    relative: Option<&str>,
    recursive: bool,
) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
    let dir = match relative {
        Some(relative) => path::guest_path(relative),
        None => WORKSPACE.to_owned(),
    };
    let site = target.site("list");
    if let Some(relative) = relative {
        preflight(target, &site, &dir, relative, Expect::Directory).await?;
    }
    // %y is f/d/l; a link reports as a file (its target's bytes are not the
    // workspace's to read here). %T@ is the mtime as epoch seconds.
    let depth = if recursive {
        String::new()
    } else {
        " -maxdepth 1".to_owned()
    };
    let script = format!(
        "find {} {} -mindepth 1 -printf '%P\\t%y\\t%s\\t%T@\\0'",
        shell_quote(&dir),
        depth
    );
    let attached = target.attach(&site, ["sh", "-c", &script], false).await?;
    Ok(Box::pin(collect_stdout(site, attached)))
}

/// Parses ['list'] output: NUL-separated 'path<TAB>type<TAB>size<TAB>mtime' records.
///
/// Directory sizes are reported as 0 (a guest directory's own block size is
/// not content); a malformed record is skipped, never fatal.
pub fn parse_listing(bytes: &[u8]) -> Vec<ListingEntry> {
    let mut entries = Vec::new();
    for record in bytes.split(|byte| *byte == 0) {
        if record.is_empty() {
            continue;
        }
        let text = String::from_utf8_lossy(record);
        let mut fields = text.split('\t');
        let (Some(path), Some(kind), Some(size), Some(mtime)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if path.is_empty() {
            continue;
        }
        let target = fields.next().filter(|target| !target.is_empty());
        let kind = match kind {
            "d" => EntryKind::Dir,
            "l" => EntryKind::Symlink,
            _ => EntryKind::File,
        };
        entries.push(ListingEntry {
            path: path.to_owned(),
            kind,
            size: if kind == EntryKind::File {
                size.parse().unwrap_or(0)
            } else {
                0
            },
            modified: parse_mtime(mtime),
            target: target.map(str::to_owned),
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    entries
}

fn parse_mtime(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::TimeZone;
    let (secs, _) = text.split_once('.').unwrap_or((text, ""));
    chrono::Utc.timestamp_opt(secs.parse().ok()?, 0).single()
}

/// What a read expects at its path.
#[derive(Clone, Copy, Debug)]
enum Expect {
    /// A regular file (or anything that is not a directory).
    File,
    /// A directory.
    Directory,
}

/// Exit code of the preflight check when the path does not exist.
const PATH_MISSING: i32 = 20;
/// Exit code of the preflight check when the path is the wrong kind.
const PATH_WRONG_KIND: i32 = 21;

/// The shell check run before a read streams: it exits [`PATH_MISSING`] or
/// [`PATH_WRONG_KIND`] so the caller answers 404 or 422 before any body byte.
fn preflight_script(guest: &str, expect: Expect) -> String {
    let quoted = shell_quote(guest);
    let kind = match expect {
        Expect::File => format!("[ -d {quoted} ] && exit {PATH_WRONG_KIND}"),
        Expect::Directory => format!("[ -d {quoted} ] || exit {PATH_WRONG_KIND}"),
    };
    format!("[ -e {quoted} ] || exit {PATH_MISSING}; {kind}; exit 0")
}

/// The error a preflight exit `code` means for `relative`, if any.
fn preflight_error(code: Option<i32>, relative: &str, expect: Expect) -> Option<SandboxError> {
    match code {
        Some(0) => None,
        Some(PATH_MISSING) => Some(SandboxError::PathNotFound {
            path: relative.to_owned(),
        }),
        Some(PATH_WRONG_KIND) => Some(SandboxError::Invalid {
            detail: match expect {
                Expect::File => format!("{relative} is a directory, not a file"),
                Expect::Directory => format!("{relative} is not a directory"),
            },
        }),
        Some(code) => Some(SandboxError::Exec(format!(
            "path check exited with status {code}"
        ))),
        None => Some(SandboxError::Exec(
            "path check finished without an exit status".to_owned(),
        )),
    }
}

/// Checks `guest` exists and is the expected kind before a read streams, so a
/// missing path is a 404 problem rather than a 200 whose body aborts.
async fn preflight(
    target: Target<'_>,
    site: &Site,
    guest: &str,
    relative: &str,
    expect: Expect,
) -> Result<()> {
    let mut attached = target
        .attach(site, ["sh", "-c", &preflight_script(guest, expect)], false)
        .await?;
    let status = attached.take_status();
    let stdout = attached.stdout();
    let stderr = attached.stderr();
    let _ = tokio::join!(drain_head(stdout), drain_head(stderr));
    let status = match status {
        Some(status) => status.await,
        None => None,
    };
    let code = match &status {
        None => None,
        Some(status) => exit_code_of(Some(status)).or(Some(-1)),
    };
    match preflight_error(code, relative, expect) {
        Some(err) => Err(site.fail(err)),
        None => Ok(()),
    }
}

/// Reads stdout to completion and then fails when the command did not exit 0,
/// which is how a missing file surfaces.
fn collect_stdout(
    site: Site,
    mut attached: AttachedProcess,
) -> impl Stream<Item = std::result::Result<Bytes, SandboxError>> {
    async_stream::stream! {
        let mut stdout = attached.stdout();
        let status = attached.take_status();
        let mut buf = vec![0u8; READ_CHUNK];
        while let Some(stdout) = stdout.as_mut() {
            match stdout.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => yield Ok(Bytes::copy_from_slice(&buf[..n])),
                Err(err) => {
                    yield Err(site.fail(SandboxError::Exec(err.to_string())));
                    return;
                }
            }
        }
        if let Some(status) = status {
            let code = exit_code_of(status.await.as_ref());
            if code != Some(0) {
                yield Err(SandboxError::Exec(format!(
                    "command exited with status {}",
                    code.map_or_else(|| "unknown".to_owned(), |code| code.to_string())
                )));
            }
        }
    }
}

/// What a command exiting non-zero after [`pipe_stdin`] means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExitFailure {
    /// The sandbox could not do the work: `unavailable` (503).
    Unavailable,
    /// The caller's bytes were refused: `invalid-input` (422).
    InvalidInput,
}

/// Writes `contents` to the command's stdin and reports a failed command with
/// the head of its stderr, classified by `on_exit` when it exited non-zero.
async fn pipe_stdin(
    mut attached: AttachedProcess,
    contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
    on_exit: ExitFailure,
) -> Result<()> {
    let status = attached.take_status();
    let stderr = attached.stderr();
    let writer = attached.stdin();
    let write = async move {
        match writer {
            Some(mut writer) => write_all(&mut writer, contents, false).await,
            None => Ok(()),
        }
    };
    let (written, stderr) = tokio::join!(write, drain_head(stderr));
    let status = match status {
        Some(status) => status.await,
        None => None,
    };
    if let Some(error) = command_failure(status.as_ref(), &stderr, on_exit) {
        return Err(error);
    }
    written
}

/// The error for a finished command, or `None` when it succeeded: a non-zero
/// exit is classified by `on_exit`; a command that never ran is always
/// `unavailable`.
fn command_failure(
    status: Option<&Status>,
    stderr: &[u8],
    on_exit: ExitFailure,
) -> Option<SandboxError> {
    let failure = failure_of(status, stderr)?;
    let exited = exit_code_of(status).is_some();
    Some(match on_exit {
        ExitFailure::InvalidInput if exited => SandboxError::Invalid { detail: failure },
        _ => SandboxError::Exec(failure),
    })
}

/// Most stderr bytes a failure message quotes.
const STDERR_HEAD: usize = 1024;

/// Reads `reader` to its end, keeping the first [`STDERR_HEAD`] bytes.
///
/// The rest is drained, not left unread, so a chatty command never blocks on
/// a full pipe.
async fn drain_head<R>(reader: Option<R>) -> Vec<u8>
where
    R: AsyncRead + Unpin,
{
    let mut head = Vec::new();
    let Some(mut reader) = reader else {
        return head;
    };
    let mut buf = vec![0u8; READ_CHUNK];
    while let Ok(n) = reader.read(&mut buf).await {
        if n == 0 {
            break;
        }
        let keep = n.min(STDERR_HEAD - head.len());
        head.extend_from_slice(&buf[..keep]);
    }
    head
}

/// Why a finished command failed, or `None` when it succeeded.
///
/// A status without an exit code (the runtime could not start the command at
/// all) is a failure too, reported with the status message.
fn failure_of(status: Option<&Status>, stderr: &[u8]) -> Option<String> {
    let status = status?;
    let mut failure = match exit_code_of(Some(status)) {
        Some(0) => return None,
        Some(code) => format!("command exited with status {code}"),
        None => format!(
            "command did not run: {}",
            status
                .message
                .as_deref()
                .or(status.reason.as_deref())
                .unwrap_or("no status message")
        ),
    };
    let stderr = String::from_utf8_lossy(stderr);
    let stderr = stderr.trim();
    if !stderr.is_empty() {
        failure.push_str(": ");
        failure.push_str(stderr);
    }
    Some(failure)
}

async fn write_all<W>(
    writer: &mut W,
    mut contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
    keep_open: bool,
) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    use futures::StreamExt;
    while let Some(chunk) = contents.next().await {
        writer
            .write_all(&chunk?)
            .await
            .map_err(|err| SandboxError::Exec(err.to_string()))?;
    }
    if keep_open {
        writer
            .flush()
            .await
            .map_err(|err| SandboxError::Exec(err.to_string()))?;
        std::future::pending::<()>().await;
        return Ok(());
    }
    writer
        .shutdown()
        .await
        .map_err(|err| SandboxError::Exec(err.to_string()))
}

async fn read_some<R>(reader: Option<&mut R>, buf: &mut [u8]) -> std::io::Result<usize>
where
    R: AsyncRead + Unpin,
{
    match reader {
        Some(reader) => reader.read(buf).await,
        None => Ok(0),
    }
}

/// Text chunks travel as a string; anything else is base64 with `encoding` set (S3).
fn chunk_event(stdout: bool, bytes: &[u8]) -> ExecEvent {
    let (data, encoding) = match std::str::from_utf8(bytes) {
        Ok(text) => (text.to_owned(), None),
        Err(_) => (
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes),
            Some("base64".to_owned()),
        ),
    };
    if stdout {
        ExecEvent::Stdout { data, encoding }
    } else {
        ExecEvent::Stderr { data, encoding }
    }
}

/// The exit code carried by the exec status channel.
///
/// The remotecommand status reports success with no causes, and a failure as a
/// `StatusCause` whose reason is `ExitCode` and whose message is the code.
fn exit_code_of(status: Option<&Status>) -> Option<i32> {
    let status = status?;
    if status.status.as_deref() == Some("Success") {
        return Some(0);
    }
    status
        .details
        .as_ref()?
        .causes
        .as_ref()?
        .iter()
        .find_map(|cause| {
            (cause.reason.as_deref() == Some("ExitCode"))
                .then(|| cause.message.as_deref().unwrap_or("").parse().ok())
                .flatten()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(command: Vec<&str>, cwd: Option<&str>, env: Vec<(&str, &str)>) -> ExecRequest {
        ExecRequest {
            command: command.into_iter().map(str::to_owned).collect(),
            cwd: cwd.map(str::to_owned),
            env: env
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
            timeout_seconds: None,
            git_fence: None,
        }
    }

    #[test]
    fn the_command_is_quoted_and_scoped_to_the_workspace() {
        let command = build_command(
            &request(vec!["echo", "a b"], Some("dir"), vec![("A", "x y")]),
            &[],
        );
        assert_eq!(
            command,
            vec![
                "sh",
                "-c",
                "PATH=\"$PATH${DAIMYO_NIX_BIN:+:$DAIMYO_NIX_BIN}\" && \
                 cd -- '/workspace/dir' && export 'A=x y' && exec 'echo' 'a b'"
            ]
        );
    }

    #[test]
    fn a_quote_in_an_argument_cannot_break_out() {
        let command = build_command(&request(vec!["echo", "a'b"], None, vec![]), &[]);
        assert!(
            command[2].ends_with(" && exec 'echo' 'a'\\''b'"),
            "{}",
            command[2]
        );
    }

    /// A Nix sandbox's `nix` lands on the image's own `PATH`; elsewhere the
    /// prefix expands to the unchanged `PATH`.
    #[test]
    fn execs_append_the_nix_bin_directory_only_when_the_pod_names_one() {
        let script = &build_command(&request(vec!["nix", "--version"], None, vec![]), &[])[2];
        let run = |nix_bin: Option<&str>| {
            let mut sh = std::process::Command::new("sh");
            sh.env_clear().env("PATH", "/usr/bin:/bin");
            if let Some(dir) = nix_bin {
                sh.env(NIX_BIN_ENV, dir);
            }
            let probe = script.replace("exec 'nix' '--version'", "printf %s \"$PATH\"");
            let out = sh.arg("-c").arg(probe).output().expect("sh runs");
            String::from_utf8(out.stdout).expect("utf-8")
        };
        assert_eq!(run(None), "/usr/bin:/bin");
        assert_eq!(
            run(Some("/opt/daimyo/nix/bin")),
            "/usr/bin:/bin:/opt/daimyo/nix/bin"
        );
    }

    /// The git proxy's bearer token (§10.3) must stay out of the argv that
    /// `/proc/<pid>/cmdline` shows and the API server's audit log records.
    #[test]
    fn hidden_values_never_reach_the_command_vector() {
        let token = "eyJhbGciOiJFUzI1NiJ9.c2VjcmV0.c2ln";
        let header = format!("Authorization: Bearer {token}");
        let hidden = vec![
            (
                "GIT_CONFIG_KEY_0".to_owned(),
                "http.https://daimyo.example/v1/git/.extraHeader".to_owned(),
            ),
            ("GIT_CONFIG_VALUE_0".to_owned(), header.clone()),
            ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        ];
        let req = request(vec!["git", "fetch"], Some("repo"), vec![("A", "b")]);
        let built = exec_command(&req, &hidden).expect("valid hidden env");
        for arg in &built.argv {
            assert!(!arg.contains(token), "token in argv: {arg}");
        }
        assert!(
            built.argv[2]
                .contains("IFS= read -r GIT_CONFIG_VALUE_0 && export GIT_CONFIG_VALUE_0 && ")
        );
        let prelude = built.stdin_prelude.expect("a prelude");
        assert_eq!(
            prelude,
            Bytes::from(format!(
                "http.https://daimyo.example/v1/git/.extraHeader\n{header}\n1\n"
            ))
        );
        let plain = exec_command(&req, &[]).expect("no hidden env");
        assert_eq!(plain.stdin_prelude, None);
        assert_eq!(plain.argv, build_command(&req, &[]));
    }

    /// Run by a real `sh`: the hidden variables are exported (over a
    /// caller's of the same name) and the command still reads the caller's
    /// stdin, byte for byte, after the prelude.
    #[test]
    fn hidden_values_reach_the_command_and_leave_its_stdin_intact() {
        use std::io::Write;
        let hidden = vec![
            ("SECRET".to_owned(), " spaced \\ value ".to_owned()),
            ("A".to_owned(), "hidden".to_owned()),
        ];
        let req = request(
            vec!["sh", "-c", "printf '[%s][%s]' \"$SECRET\" \"$A\"; cat"],
            None,
            vec![("A", "caller")],
        );
        let built = exec_command(&req, &hidden).expect("valid hidden env");
        let mut child = std::process::Command::new(&built.argv[0])
            .args(&built.argv[1..])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh runs");
        let mut stdin = child.stdin.take().expect("stdin");
        stdin
            .write_all(&built.stdin_prelude.expect("a prelude"))
            .expect("prelude written");
        stdin.write_all(b"caller\nstdin").expect("stdin written");
        drop(stdin);
        let out = child.wait_with_output().expect("sh exits");
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8(out.stdout).expect("utf-8"),
            "[ spaced \\ value ][hidden]caller\nstdin"
        );
    }

    #[test]
    fn hidden_values_with_line_breaks_or_odd_names_are_refused() {
        let req = request(vec!["true"], None, vec![]);
        for hidden in [
            vec![("A".to_owned(), "two\nlines".to_owned())],
            vec![("NOT-AN-IDENT".to_owned(), "x".to_owned())],
            vec![("1A".to_owned(), "x".to_owned())],
            vec![("A;rm".to_owned(), "x".to_owned())],
        ] {
            assert!(
                matches!(
                    exec_command(&req, &hidden),
                    Err(SandboxError::Invalid { .. })
                ),
                "{hidden:?}"
            );
        }
    }

    #[test]
    fn archive_directories_stay_inside_the_workspace() {
        assert_eq!(path::guest_path("dir/sub"), "/workspace/dir/sub");
        assert_eq!(path::guest_path("dir"), "/workspace/dir");
        assert_eq!(path::parent("/workspace/a/b.txt"), "/workspace/a");
        assert_eq!(path::parent("/workspace"), "/");
    }

    #[test]
    fn binary_chunks_are_base64_encoded() {
        let event = chunk_event(true, &[0xff, 0xfe, 0x00]);
        assert_eq!(
            event,
            ExecEvent::Stdout {
                data: "//4A".to_owned(),
                encoding: Some("base64".to_owned())
            }
        );
        let event = chunk_event(false, b"plain text");
        assert_eq!(
            event,
            ExecEvent::Stderr {
                data: "plain text".to_owned(),
                encoding: None
            }
        );
    }

    fn exit_status(code: &str) -> Status {
        use k8s_openapi::apimachinery::pkg::apis::meta::v1::{StatusCause, StatusDetails};
        Status {
            status: Some("Failure".to_owned()),
            reason: Some("NonZeroExitCode".to_owned()),
            details: Some(StatusDetails {
                causes: Some(vec![StatusCause {
                    reason: Some("ExitCode".to_owned()),
                    message: Some(code.to_owned()),
                    ..StatusCause::default()
                }]),
                ..StatusDetails::default()
            }),
            ..Status::default()
        }
    }

    #[test]
    fn a_failed_write_quotes_the_exit_code_and_stderr() {
        assert_eq!(
            failure_of(
                Some(&exit_status("1")),
                b"tee: /workspace/a: Permission denied\n"
            ),
            Some("command exited with status 1: tee: /workspace/a: Permission denied".to_owned())
        );
        let success = Status {
            status: Some("Success".to_owned()),
            ..Status::default()
        };
        assert_eq!(failure_of(Some(&success), b"noise"), None);
        assert_eq!(failure_of(None, b""), None);
    }

    #[test]
    fn a_status_without_an_exit_code_is_a_failure() {
        let status = Status {
            status: Some("Failure".to_owned()),
            message: Some("container not running".to_owned()),
            ..Status::default()
        };
        assert_eq!(
            failure_of(Some(&status), b""),
            Some("command did not run: container not running".to_owned())
        );
    }

    /// An archive `tar` cannot extract is the caller's input (422); a write
    /// that fails, or a command that never ran, stays unavailable (503).
    #[test]
    fn an_unextractable_archive_is_invalid_input() {
        let stderr = b"tar: This does not look like a tar archive\n";
        let error = command_failure(Some(&exit_status("2")), stderr, ExitFailure::InvalidInput)
            .expect("a failure");
        let problem = error.problem();
        assert_eq!(problem.status(), 422, "{problem:?}");
        assert!(
            problem
                .detail
                .as_deref()
                .is_some_and(|detail| detail.contains("does not look like a tar archive")),
            "{problem:?}"
        );
        assert!(!problem.extra.contains_key("retry_after"), "{problem:?}");

        let write = command_failure(Some(&exit_status("1")), b"", ExitFailure::Unavailable)
            .expect("a failure");
        assert_eq!(write.problem().status(), 503);

        let not_run = Status {
            status: Some("Failure".to_owned()),
            message: Some("container not running".to_owned()),
            ..Status::default()
        };
        let error =
            command_failure(Some(&not_run), b"", ExitFailure::InvalidInput).expect("a failure");
        assert_eq!(error.problem().status(), 503);
        assert!(command_failure(None, b"", ExitFailure::InvalidInput).is_none());
    }

    /// The verbs the chart's tasks-namespace Role grants on `pods/exec`.
    fn chart_exec_verbs() -> Vec<String> {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/helm/daimyo/templates/rbac.yaml"
        );
        let rbac = std::fs::read_to_string(path).expect("the chart's rbac.yaml");
        let mut lines = rbac.lines();
        lines
            .find(|line| line.trim() == r#"resources: ["pods/exec"]"#)
            .expect("a pods/exec rule in rbac.yaml");
        let verbs = lines
            .next()
            .and_then(|line| line.trim().strip_prefix("verbs:"))
            .expect("the verbs line of the pods/exec rule");
        serde_json::from_str(verbs.trim()).expect("verbs as a flow list")
    }

    /// kube-rs execs over a WebSocket, which is an HTTP GET that the API server
    /// authorizes as `get pods/exec` (and, from Kubernetes 1.35, also as
    /// `create`). A Role with only `create` lets SPDY clients like kubectl's
    /// fallback through but refuses every sandbox exec with a 403.
    #[test]
    fn the_chart_grants_every_verb_the_exec_upgrade_needs() {
        let request = kube::core::Request::new("/api/v1/namespaces/tasks/pods")
            .exec("sandbox-x", ["true"], &attach_params(true))
            .expect("an exec request");
        let verb = match *request.method() {
            http::Method::GET => "get",
            http::Method::POST => "create",
            ref other => panic!("unexpected exec method {other}"),
        };
        let granted = chart_exec_verbs();
        for needed in [verb, "create"] {
            assert!(
                granted.iter().any(|granted| granted == needed),
                "the tasks Role grants pods/exec {granted:?} but exec needs {needed:?}"
            );
        }
    }

    /// The preflight distinguishes missing paths (404) and wrong kinds (422)
    /// before a read streams any byte (D-H6).
    #[test]
    fn preflight_maps_missing_paths_and_wrong_kinds() {
        let root = std::env::temp_dir().join(format!("daimyo-preflight-{}", std::process::id()));
        std::fs::create_dir_all(root.join("dir")).unwrap();
        std::fs::write(root.join("file.txt"), b"x").unwrap();
        let run = |name: &str, expect: Expect| {
            let guest = root.join(name);
            let status = std::process::Command::new("sh")
                .arg("-c")
                .arg(preflight_script(guest.to_str().unwrap(), expect))
                .status()
                .unwrap();
            preflight_error(status.code(), name, expect).map(|err| err.problem().status())
        };
        assert_eq!(run("file.txt", Expect::File), None);
        assert_eq!(run("missing.txt", Expect::File), Some(404));
        assert_eq!(run("dir", Expect::File), Some(422));
        assert_eq!(run("dir", Expect::Directory), None);
        assert_eq!(run("missing", Expect::Directory), Some(404));
        assert_eq!(run("file.txt", Expect::Directory), Some(422));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn listing_records_parse_and_sort() {
        let bytes =
            b"dir\td\t4096\t1700000000.5\0a.txt\tf\t3\t1700000001\0dir/b.txt\tf\t1\t1700000002\0";
        let entries = parse_listing(bytes);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].path, "a.txt");
        assert_eq!(entries[0].kind, EntryKind::File);
        assert_eq!(entries[0].size, 3);
        assert!(entries[0].modified.is_some());
        assert_eq!(entries[1].path, "dir");
        assert_eq!(entries[1].kind, EntryKind::Dir);
        assert_eq!(
            entries[1].size, 0,
            "a directory's block size is not content"
        );
        assert_eq!(entries[2].path, "dir/b.txt");
        assert!(parse_listing(b"garbage").is_empty());
    }
}
