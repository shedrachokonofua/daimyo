//! The member protocol of a swarm sandbox: one JSON [`Request`] in, one JSON [`Reply`] out.
//!
//! The server's `POST /v1/swarms/{id}/sandbox/calls` takes a [`Request`] from a
//! member and answers a [`Reply`]. It runs [`Request::Exec`] itself through
//! `daimyo-exec shell`, and hands every other request to `daimyo-exec op` on
//! stdin, whose stdout is the reply. Paths are relative to the member's work
//! root, use `/`, and the empty string is the root.

use serde::{Deserialize, Serialize};

/// Bytes as standard base64 in JSON.
pub mod b64 {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    /// Serializes bytes as base64.
    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    /// Deserializes base64 into bytes.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(serde::de::Error::custom)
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
        /// `None` when the script was killed (timeout or signal).
        exit_code: Option<i32>,
        /// Stdout, at most `maxOutputBytes`.
        #[serde(with = "b64")]
        stdout: Vec<u8>,
        /// Stderr, at most `maxOutputBytes`.
        #[serde(with = "b64")]
        stderr: Vec<u8>,
        /// More output was produced than kept.
        truncated: bool,
        /// The script ran past its timeout.
        timed_out: bool,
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
            exit_code: None,
            stdout: b"x".to_vec(),
            stderr: Vec::new(),
            truncated: true,
            timed_out: true,
        };
        let text = serde_json::to_string(&reply).unwrap();
        assert!(text.contains(r#""result":"exec""#), "{text}");
        assert!(text.contains(r#""timedOut":true"#), "{text}");
        assert_eq!(serde_json::from_str::<Reply>(&text).unwrap(), reply);
        assert!(
            serde_json::from_str::<Request>(r#"{"op":"read","path":"x","maxBytes":1,"extra":1}"#)
                .is_err()
        );
    }
}
