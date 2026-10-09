//! Exec over `pods/exec`: command, files and archives (S3, S4).

use std::pin::Pin;

use bytes::Bytes;
use futures::Stream;
use k8s_openapi::api::core::v1::Pod;
use kube::Api;
use kube::api::{AttachParams, AttachedProcess};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{Result, SandboxError};
use crate::path::{self, WORKSPACE};
use crate::service::{ExecEvent, ExecRequest};

/// A boxed, `Send` stream of `T`.
pub type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

/// Bytes read from a guest stream per chunk.
const READ_CHUNK: usize = 16 * 1024;

/// Runs `req` in `pod` and returns the stream of its output events (S3).
///
/// `stdin` is forwarded only when the caller supplied one; the command is
/// killed once `timeout` elapses, which the caller has already clamped to the
/// sandbox's remaining TTL.
pub async fn exec(
    pods: &Api<Pod>,
    pod: &str,
    req: &ExecRequest,
    stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    timeout: std::time::Duration,
) -> Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>> {
    if req.command.is_empty() {
        return Err(SandboxError::Invalid {
            detail: "command is empty".to_owned(),
        });
    }
    let attached = pods
        .exec(pod, build_command(req), &attach_params(stdin.is_some()))
        .await?;
    Ok(Box::pin(drive(attached, stdin, timeout)))
}

/// Copies one file out of the sandbox (S4).
pub async fn read_file(
    pods: &Api<Pod>,
    pod: &str,
    relative: &str,
) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
    let attached = pods
        .exec(
            pod,
            ["cat", "--", &path::guest_path(relative)],
            &attach_params(false),
        )
        .await?;
    Ok(Box::pin(collect_stdout(attached)))
}

/// Writes one file into the sandbox through `tee` (S4).
///
/// `tee`'s own stdout is discarded: the stream we hand it is stdin only, and a
/// guest echoing the contents back would fill the pipe and deadlock.
pub async fn write_file(
    pods: &Api<Pod>,
    pod: &str,
    relative: &str,
    contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
) -> Result<()> {
    let script = format!(
        "tee -- {} >/dev/null",
        shell_quote(&path::guest_path(relative))
    );
    let attached = pods
        .exec(pod, ["sh", "-c", &script], &attach_params(true))
        .await?;
    pipe_stdin(attached, contents).await
}

/// Streams a tar archive of `relative` (or the whole workspace) out (S4).
pub async fn get_archive(
    pods: &Api<Pod>,
    pod: &str,
    relative: Option<&str>,
) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
    let (cwd, member) = archive_target(relative);
    let attached = pods
        .exec(
            pod,
            ["tar", "-c", "-C", &cwd, "--", &member],
            &attach_params(false),
        )
        .await?;
    Ok(Box::pin(collect_stdout(attached)))
}

/// Extracts a tar archive into `relative` (or the workspace root) (S4).
pub async fn put_archive(
    pods: &Api<Pod>,
    pod: &str,
    relative: Option<&str>,
    archive: BoxStream<std::result::Result<Bytes, SandboxError>>,
) -> Result<()> {
    let dir = match relative {
        Some(relative) => path::guest_path(relative),
        None => WORKSPACE.to_owned(),
    };
    let attached = pods
        .exec(pod, ["tar", "-x", "-C", &dir], &attach_params(true))
        .await?;
    pipe_stdin(attached, archive).await
}

/// The command as the guest runs it: `cd` into the requested directory, export
/// the requested environment, then `exec` the caller's argv so the exit code is
/// the command's own.
fn build_command(req: &ExecRequest) -> Vec<String> {
    let mut script = String::new();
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

fn attach_params(stdin: bool) -> AttachParams {
    AttachParams {
        container: Some(crate::manifest::CONTAINER.to_owned()),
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
    mut attached: AttachedProcess,
    stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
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
                write_all(&mut writer, contents).await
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
                            yield Err(SandboxError::Exec(err.to_string()));
                            return;
                        }
                    }
                }
                read = read_some(stderr.as_mut(), &mut stderr_buf), if stderr_open => {
                    match read {
                        Ok(0) => stderr_open = false,
                        Ok(n) => yield Ok(chunk_event(false, &stderr_buf[..n])),
                        Err(err) => {
                            yield Err(SandboxError::Exec(err.to_string()));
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
            Some(status) if !timed_out => exit_code_of(status.await),
            _ => None,
        };
        yield Ok(ExecEvent::Exit { exit_code, timed_out });
    }
}

/// Reads stdout to completion and then fails when the command did not exit 0,
/// which is how a missing file surfaces.
fn collect_stdout(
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
                    yield Err(SandboxError::Exec(err.to_string()));
                    return;
                }
            }
        }
        if let Some(status) = status {
            let code = exit_code_of(status.await);
            if code != Some(0) {
                yield Err(SandboxError::Exec(format!(
                    "command exited with status {}",
                    code.map_or_else(|| "unknown".to_owned(), |code| code.to_string())
                )));
            }
        }
    }
}

/// Writes `contents` to the command's stdin and reports a non-zero exit.
async fn pipe_stdin(
    mut attached: AttachedProcess,
    contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
) -> Result<()> {
    let status = attached.take_status();
    if let Some(mut writer) = attached.stdin() {
        write_all(&mut writer, contents).await?;
    }
    if let Some(status) = status {
        let code = exit_code_of(status.await);
        if code.is_some() && code != Some(0) {
            return Err(SandboxError::Exec(format!(
                "command exited with status {}",
                code.unwrap_or(-1)
            )));
        }
    }
    Ok(())
}

async fn write_all<W>(
    writer: &mut W,
    mut contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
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
fn exit_code_of(
    status: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Status>,
) -> Option<i32> {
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

/// The `(cwd, member)` pair `tar -c` is invoked with.
fn archive_target(relative: Option<&str>) -> (String, String) {
    match relative {
        Some(relative) => {
            let relative = relative.trim_end_matches('/');
            match relative.rsplit_once('/') {
                Some((dir, name)) => (path::guest_path(dir), name.to_owned()),
                None => (WORKSPACE.to_owned(), relative.to_owned()),
            }
        }
        None => (WORKSPACE.to_owned(), ".".to_owned()),
    }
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
        }
    }

    #[test]
    fn the_command_is_quoted_and_scoped_to_the_workspace() {
        let command = build_command(&request(
            vec!["echo", "a b"],
            Some("dir"),
            vec![("A", "x y")],
        ));
        assert_eq!(
            command,
            vec![
                "sh",
                "-c",
                "cd -- '/workspace/dir' && export 'A=x y' && exec 'echo' 'a b'"
            ]
        );
    }

    #[test]
    fn a_quote_in_an_argument_cannot_break_out() {
        let command = build_command(&request(vec!["echo", "a'b"], None, vec![]));
        assert_eq!(command[2], "exec 'echo' 'a'\\''b'");
    }

    #[test]
    fn archive_targets_stay_inside_the_workspace() {
        assert_eq!(
            archive_target(Some("dir/sub")),
            ("/workspace/dir".to_owned(), "sub".to_owned())
        );
        assert_eq!(
            archive_target(Some("file")),
            ("/workspace".to_owned(), "file".to_owned())
        );
        assert_eq!(
            archive_target(None),
            ("/workspace".to_owned(), ".".to_owned())
        );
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
}
