//! The member protocol of a swarm sandbox: one JSON [`Request`] in, one JSON [`Reply`] out.
//!
//! The server's `POST /v1/swarms/{id}/sandbox/calls` takes a [`Request`] from a
//! member and answers a [`Reply`]. It runs [`Request::Exec`] itself through
//! `daimyo-exec shell`, and hands every other request to `daimyo-exec op` on
//! stdin, whose stdout is the reply. Paths are relative to the member's work
//! root, use `/`, and the empty string is the root.

use serde::{Deserialize, Serialize};

/// Current wire protocol version between runner (`daimyo-molecule`) and server
/// (`GET /v1/swarms/{id}/sandbox/me`, `POST /v1/swarms/{id}/sandbox/calls`).
pub const PROTOCOL_VERSION: u32 = 2;

/// HTTP header carrying the runner's [`PROTOCOL_VERSION`].
pub const PROTOCOL_HEADER: &str = "x-daimyo-sandbox-protocol";

/// Validates a caller-supplied job id so it can never escape `/workspace/jobs`.
pub fn validate_job_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > 128 {
        return Err(format!("invalid job id length ({}): {id:?}", id.len()));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!(
            "invalid job id {id:?}: must match [A-Za-z0-9_-]{{1,128}}"
        ));
    }
    Ok(())
}

/// Exact terminal outcome of a remote command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum ExecOutcome {
    /// The process exited normally with this status code.
    Exited(i32),
    /// The process was terminated by this Unix signal number (e.g. `9` for `SIGKILL`).
    Signaled(i32),
    /// The process exceeded its execution timeout and was killed.
    TimedOut,
    /// The command never started (e.g. queue canceled, invalid cwd, Landlock setup failure).
    NotStarted(String),
    /// The running command or its sandbox pod disappeared before reporting an outcome.
    Lost(String),
}

impl Default for ExecOutcome {
    fn default() -> Self {
        Self::Exited(0)
    }
}

impl ExecOutcome {
    /// Returns the exit code when [`ExecOutcome::Exited`].
    pub fn exit_code(&self) -> Option<i32> {
        match self {
            Self::Exited(code) => Some(*code),
            _ => None,
        }
    }

    /// Returns the signal number when [`ExecOutcome::Signaled`].
    pub fn signal(&self) -> Option<i32> {
        match self {
            Self::Signaled(sig) => Some(*sig),
            _ => None,
        }
    }

    /// Whether the outcome is [`ExecOutcome::TimedOut`].
    pub fn is_timed_out(&self) -> bool {
        matches!(self, Self::TimedOut)
    }

    /// Low-cardinality label for telemetry spans.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Exited(_) => "exited",
            Self::Signaled(_) => "signaled",
            Self::TimedOut => "timed_out",
            Self::NotStarted(_) => "not_started",
            Self::Lost(_) => "lost",
        }
    }
}

/// Lifecycle state of a supervised remote command job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JobRunState {
    /// Process is still running.
    Running,
    /// Stop was requested; waiting for termination.
    Stopping,
    /// Process ended and its terminal [`ExecOutcome`] is recorded.
    Finished,
}

/// Appends `chunk` to `buf` while keeping the tail (last `cap` bytes),
/// adding any dropped leading byte count to `dropped`.
pub fn push_tail_capped(buf: &mut Vec<u8>, chunk: &[u8], cap: usize, dropped: &mut u64) {
    if cap == 0 {
        *dropped = dropped.saturating_add(buf.len() as u64 + chunk.len() as u64);
        buf.clear();
        return;
    }
    if chunk.len() >= cap {
        let keep = &chunk[chunk.len() - cap..];
        let drop_n = buf.len() + (chunk.len() - cap);
        *dropped = dropped.saturating_add(drop_n as u64);
        buf.clear();
        buf.extend_from_slice(keep);
        return;
    }
    let total = buf.len() + chunk.len();
    if total > cap {
        let drop_n = total - cap;
        buf.drain(..drop_n);
        *dropped = dropped.saturating_add(drop_n as u64);
    }
    buf.extend_from_slice(chunk);
}

/// Bytes as standard base64 in JSON.
pub mod b64 {
    use base64::Engine as _;
    use base64::display::Base64Display;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    /// Serializes bytes as base64, straight into the output: a body may be
    /// hundreds of megabytes.
    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&Base64Display::new(bytes, &STANDARD))
    }

    /// Deserializes base64 into bytes, straight from the input.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct Decode;
        impl serde::de::Visitor<'_> for Decode {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("base64")
            }
            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Vec<u8>, E> {
                STANDARD.decode(text).map_err(E::custom)
            }
        }
        d.deserialize_str(Decode)
    }

    /// The same for an optional value.
    pub mod option {
        use super::*;

        /// Serializes optional bytes as base64 or `null`.
        pub fn serialize<S: Serializer>(bytes: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
            match bytes {
                Some(bytes) => super::serialize(bytes, s),
                None => s.serialize_none(),
            }
        }

        /// Deserializes base64 or `null`.
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
            match Option::<String>::deserialize(d)? {
                Some(text) => base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .map(Some)
                    .map_err(serde::de::Error::custom),
                None => Ok(None),
            }
        }
    }
}

/// One member request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
pub enum Request {
    /// Run one bash script at `cwd`.
    #[serde(rename_all = "camelCase")]
    Exec {
        /// The script, run as `bash -c <command>`.
        command: String,
        /// Root-relative working directory.
        #[serde(default)]
        cwd: String,
        /// Variables added to the script's environment.
        #[serde(default)]
        env: Vec<(String, String)>,
        /// The script's stdin.
        #[serde(default, with = "b64")]
        stdin: Vec<u8>,
        /// Kill the script after this long.
        timeout_ms: u64,
        /// Keep at most this many bytes of each of stdout and stderr.
        max_output_bytes: u64,
        /// The script may not change the work tree.
        #[serde(default)]
        read_only: bool,
    },
    /// Read one whole regular file.
    #[serde(rename_all = "camelCase")]
    Read {
        /// Root-relative path.
        path: String,
        /// A larger file is [`Reply::TooLarge`].
        max_bytes: u64,
    },
    /// Create or overwrite a file, creating its parents; with `expect`, only
    /// over exactly those bytes.
    #[serde(rename_all = "camelCase")]
    Write {
        /// Root-relative path.
        path: String,
        /// The new content.
        #[serde(with = "b64")]
        content: Vec<u8>,
        /// The content the file must hold for the write to happen.
        #[serde(default, with = "b64::option")]
        expect: Option<Vec<u8>>,
    },
    /// Root-relative regular files that may match a glob pattern.
    #[serde(rename_all = "camelCase")]
    Glob {
        /// A `glob` pattern relative to the root.
        pattern: String,
    },
    /// Lines of text files under `path` matching a Rust regex.
    #[serde(rename_all = "camelCase")]
    Grep {
        /// Rust `regex` syntax, case-sensitive.
        pattern: String,
        /// A file or directory; empty is the root.
        #[serde(default)]
        path: String,
        /// Stop after this many matches.
        max_matches: u64,
    },
    /// Start a durable supervised command job identified by caller-supplied `id` (idempotent).
    #[serde(rename_all = "camelCase")]
    Start {
        /// Caller-supplied id (`[A-Za-z0-9_-]{1,128}`).
        id: String,
        /// The script, run as `bash -c <command>`.
        command: String,
        /// Root-relative working directory.
        #[serde(default)]
        cwd: String,
        /// Variables added to the script's environment.
        #[serde(default)]
        env: Vec<(String, String)>,
        /// The script's stdin.
        #[serde(default, with = "b64")]
        stdin: Vec<u8>,
        /// Kill the script after this long once started.
        timeout_ms: u64,
        /// The script may not change the work tree.
        #[serde(default)]
        read_only: bool,
        /// True when the job outlives the launching turn.
        #[serde(default)]
        background: bool,
        /// Originating tool call id, for durable `session_jobs`.
        #[serde(default)]
        tool_call_id: String,
        /// Short display label for durable `session_jobs`.
        #[serde(default)]
        label: String,
    },
    /// Read ordered bytes from a started job starting at `cursor`, optionally long-polling.
    #[serde(rename_all = "camelCase")]
    ReadJob {
        /// Job id supplied to [`Request::Start`].
        id: String,
        /// Byte offset into the job's ordered log.
        cursor: u64,
        /// Long-poll duration in milliseconds (capped server-side).
        #[serde(default)]
        wait_ms: u64,
        /// Maximum bytes to return (capped server-side).
        #[serde(default)]
        max_bytes: u64,
    },
    /// Stop a started job (`SIGTERM`, grace, then `SIGKILL`).
    #[serde(rename_all = "camelCase")]
    StopJob {
        /// Job id supplied to [`Request::Start`].
        id: String,
    },
}

/// One line a grep matched.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrepMatch {
    /// Root-relative path.
    pub path: String,
    /// 1-based line number.
    pub line: u64,
    /// The line, without its terminator, lossily decoded.
    pub text: String,
}

/// The answer to one [`Request`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "camelCase")]
pub enum Reply {
    /// What an exec produced.
    #[serde(rename_all = "camelCase")]
    Exec {
        /// Authoritative outcome union (`exited`, `signaled`, `timedOut`, `notStarted`, `lost`).
        #[serde(default)]
        outcome: ExecOutcome,
        /// `None` when the script did not exit normally.
        exit_code: Option<i32>,
        /// Stdout, tail kept up to `maxOutputBytes`.
        #[serde(with = "b64")]
        stdout: Vec<u8>,
        /// Stderr, tail kept up to `maxOutputBytes`.
        #[serde(with = "b64")]
        stderr: Vec<u8>,
        /// More output was produced than kept.
        truncated: bool,
        /// Leading stdout bytes dropped (tail kept).
        #[serde(default)]
        stdout_dropped_bytes: u64,
        /// Leading stderr bytes dropped (tail kept).
        #[serde(default)]
        stderr_dropped_bytes: u64,
        /// The script ran past its timeout.
        timed_out: bool,
        /// Milliseconds spent queued waiting for placement.
        #[serde(default)]
        queue_ms: u64,
        /// Milliseconds spent restoring/preparing workspace mounts.
        #[serde(default)]
        restore_ms: u64,
        /// Milliseconds spent executing after start.
        #[serde(default)]
        exec_ms: u64,
        /// Whether the requested timeout was clamped to the server maximum.
        #[serde(default)]
        timeout_clamped: bool,
        /// Effective execution timeout in milliseconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_timeout_ms: Option<u64>,
    },
    /// Reply to [`Request::Start`].
    #[serde(rename_all = "camelCase")]
    JobStarted {
        /// Job id.
        id: String,
        /// Current job state.
        state: JobRunState,
        /// Milliseconds spent queued waiting for placement.
        #[serde(default)]
        queue_ms: u64,
        /// Milliseconds spent restoring/preparing workspace mounts.
        #[serde(default)]
        restore_ms: u64,
        /// Whether the requested timeout was clamped to the server maximum.
        #[serde(default)]
        timeout_clamped: bool,
        /// Effective execution timeout in milliseconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_timeout_ms: Option<u64>,
    },
    /// Reply to [`Request::ReadJob`].
    #[serde(rename_all = "camelCase")]
    JobChunk {
        /// Job id.
        id: String,
        /// Ordered log bytes starting at the requested cursor.
        #[serde(with = "b64")]
        bytes: Vec<u8>,
        /// Cursor to pass on the next read.
        next_cursor: u64,
        /// Current job state.
        state: JobRunState,
        /// Terminal outcome once `state == JobRunState::Finished`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<ExecOutcome>,
        /// Milliseconds spent executing after start.
        #[serde(default)]
        exec_ms: u64,
        /// Total leading bytes dropped if the job log exceeded its cap.
        #[serde(default)]
        dropped_bytes: u64,
    },
    /// Reply to [`Request::StopJob`].
    #[serde(rename_all = "camelCase")]
    JobStopped {
        /// Job id.
        id: String,
        /// Current job state after stop signaling.
        state: JobRunState,
        /// Terminal outcome once finished.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<ExecOutcome>,
    },
    /// A file's bytes.
    Content {
        /// The bytes.
        #[serde(with = "b64")]
        content: Vec<u8>,
    },
    /// A write happened.
    Written,
    /// Glob candidates.
    Paths {
        /// Root-relative regular-file paths.
        paths: Vec<String>,
        /// The walk stopped at its cap.
        truncated: bool,
    },
    /// Grep matches, by path then line.
    Matches {
        /// The matches.
        matches: Vec<GrepMatch>,
    },
    /// The path does not exist, or is not a regular file.
    NotFound,
    /// The file is this many bytes, over the limit.
    TooLarge {
        /// The file's size.
        size: u64,
    },
    /// A conditional write found other content.
    Conflict,
    /// Anything else, with a message for the model.
    Failed {
        /// What went wrong.
        message: String,
    },
}

impl Reply {
    /// A [`Reply::Failed`].
    pub fn failed(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
        }
    }
}

/// What a member learns about its container before using it
/// (`GET /v1/swarms/{id}/sandbox/me`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Describe {
    /// Whether the caller's role has a member container at all.
    pub enabled: bool,
    /// Protocol version spoken by the server (`PROTOCOL_VERSION`).
    #[serde(default)]
    pub protocol_version: u32,
    /// Free text about the environment, for the model.
    #[serde(default)]
    pub description: String,
    /// Native commands known to be available.
    #[serde(default)]
    pub commands: Vec<String>,
}

/// One operation of the server's workspace materialization (roadmap #42)
/// on a directory `root` under the work root: never a member's request.
/// Paths are relative to `root`. `daimyo-exec target` takes one on stdin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
pub enum TargetRequest {
    /// Every regular file and symlink under `root`, hashed, not descending
    /// into directories named in `skipNames` or at a path in `skipPaths`.
    #[serde(rename_all = "camelCase")]
    Scan {
        /// The directory, relative to the work root.
        root: String,
        /// Directory names skipped at any depth.
        #[serde(default)]
        skip_names: Vec<String>,
        /// Root-relative directories skipped with everything below.
        #[serde(default)]
        skip_paths: Vec<String>,
    },
    /// Writes each entry, replacing whatever is at its path; a file or
    /// link in the way of a parent is replaced by a directory.
    #[serde(rename_all = "camelCase")]
    Put {
        /// The directory, relative to the work root.
        root: String,
        /// The files and links.
        entries: Vec<Entry>,
    },
    /// Removes the files and links at `paths`, then directories left empty.
    #[serde(rename_all = "camelCase")]
    Remove {
        /// The directory, relative to the work root.
        root: String,
        /// The paths.
        paths: Vec<String>,
    },
    /// The files and links at `paths` (missing ones left out).
    #[serde(rename_all = "camelCase")]
    Pull {
        /// The directory, relative to the work root.
        root: String,
        /// The paths.
        paths: Vec<String>,
    },
}

/// A file or symlink with its bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    /// Path relative to the target root.
    pub path: String,
    /// The body of a file (empty for a link).
    #[serde(default, with = "b64")]
    pub content: Vec<u8>,
    /// Any execute bit (files only).
    #[serde(default)]
    pub executable: bool,
    /// The target of a symlink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

/// A scanned file or symlink.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryMeta {
    /// Path relative to the target root.
    pub path: String,
    /// Size in bytes (0 for a link).
    pub size: u64,
    /// Lowercase hex SHA-256 of the body (of the link target for a link).
    pub sha256: String,
    /// Any execute bit (files only).
    #[serde(default)]
    pub executable: bool,
    /// The target of a symlink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

/// The answer to a [`TargetRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "camelCase")]
pub enum TargetReply {
    /// What a scan found.
    Tree {
        /// By path.
        entries: Vec<EntryMeta>,
        /// How many files were read to hash them; the others are proven
        /// unchanged. Older releases read every file and do not say.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read: Option<u64>,
    },
    /// What a pull read.
    Entries {
        /// By path.
        entries: Vec<Entry>,
    },
    /// A put or remove happened.
    Done,
    /// It failed.
    Failed {
        /// Why.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_trip_with_base64_bytes() {
        let write: Request = serde_json::from_str(
            r#"{"op":"write","path":"a/b.txt","content":"aGk=","expect":null}"#,
        )
        .unwrap();
        assert_eq!(
            write,
            Request::Write {
                path: "a/b.txt".into(),
                content: b"hi".to_vec(),
                expect: None
            }
        );
        let exec: Request = serde_json::from_str(
            r#"{"op":"exec","command":"ls","timeoutMs":5,"maxOutputBytes":9}"#,
        )
        .unwrap();
        assert!(matches!(exec, Request::Exec { read_only: false, ref cwd, .. } if cwd.is_empty()));
        let reply = Reply::Exec {
            outcome: ExecOutcome::TimedOut,
            exit_code: None,
            stdout: b"x".to_vec(),
            stderr: Vec::new(),
            truncated: true,
            stdout_dropped_bytes: 12,
            stderr_dropped_bytes: 0,
            timed_out: true,
            queue_ms: 5,
            restore_ms: 2,
            exec_ms: 9,
            timeout_clamped: false,
            effective_timeout_ms: Some(100),
        };
        let text = serde_json::to_string(&reply).unwrap();
        assert!(text.contains(r#""result":"exec""#), "{text}");
        assert!(text.contains(r#""timedOut":true"#), "{text}");
        assert!(text.contains(r#""kind":"timedOut""#), "{text}");
        assert_eq!(serde_json::from_str::<Reply>(&text).unwrap(), reply);
        let mut tail = Vec::new();
        let mut dropped = 0u64;
        push_tail_capped(&mut tail, b"abcdef", 4, &mut dropped);
        push_tail_capped(&mut tail, b"gh", 4, &mut dropped);
        assert_eq!(tail, b"efgh");
        assert_eq!(dropped, 4);
        assert!(
            serde_json::from_str::<Request>(r#"{"op":"read","path":"x","maxBytes":1,"extra":1}"#)
                .is_err()
        );
    }
}
