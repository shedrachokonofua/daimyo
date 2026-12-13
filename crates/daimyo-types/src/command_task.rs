//! Durable model-free command task types and validation (§8.6).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::crd::{GrantSpec, Resources};

/// Maximum captured byte size of a command task's `resultPath` file (64 KiB, §8.6).
pub const COMMAND_RESULT_MAX_BYTES: usize = 64 * 1024;

/// Maximum length of a command task's relative `resultPath`.
const MAX_RESULT_PATH_LEN: usize = 256;

/// Validates a command task's `resultPath`: relative to the writable output
/// directory, no leading `/`, no `\`, no null/control chars, no `.` or `..`
/// components, no trailing `/` (§8.6).
pub fn validate_result_path(path: &str) -> Result<(), String> {
    if path.is_empty() || path.len() > MAX_RESULT_PATH_LEN {
        return Err(format!(
            "resultPath must be 1..={MAX_RESULT_PATH_LEN} bytes"
        ));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(
            "resultPath must be a relative file path without leading or trailing '/'".into(),
        );
    }
    if path.contains('\\') || path.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("resultPath contains forbidden characters".into());
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(format!(
                "resultPath {path:?} contains invalid path segment {segment:?}"
            ));
        }
    }
    Ok(())
}

/// Validates a canonical hyphenated UUID string (`8-4-4-4-12` ASCII hex).
pub fn validate_assignment_uuid(raw: &str) -> Result<(), String> {
    let bytes = raw.as_bytes();
    if bytes.len() != 36 {
        return Err(format!("assignment must be a canonical UUID, got {raw:?}"));
    }
    for (idx, &b) in bytes.iter().enumerate() {
        let is_dash = matches!(idx, 8 | 13 | 18 | 23);
        if is_dash {
            if b != b'-' {
                return Err(format!("assignment must be a canonical UUID, got {raw:?}"));
            }
        } else if !b.is_ascii_hexdigit() {
            return Err(format!("assignment must be a canonical UUID, got {raw:?}"));
        }
    }
    Ok(())
}

/// Frozen command task specification persisted at admission so retries and
/// restarts never drift if the `SandboxClass` later changes (§8.6).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandTaskSpec {
    /// Name of the `SandboxClass` resolved at admission.
    pub class: String,
    /// Pinned container image reference (`repository@sha256:<64 hex>`).
    pub image: String,
    /// Non-empty argument vector executed once.
    pub command: Vec<String>,
    /// Relative path under the writable output directory to capture (<= 64 KiB).
    pub result_path: String,
    /// Structured JSON input object passed to the command via `/workspace/input.json`.
    pub input: Value,
    /// Compute resources frozen from `SandboxClassSpec.resources`.
    pub resources: Resources,
    /// Static environment variables frozen from `SandboxClassSpec.env`.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Effective capped deadline duration in seconds.
    pub effective_deadline_secs: u64,
    /// Admitted model-free grants frozen at admission.
    #[serde(default)]
    pub grants: Vec<GrantSpec>,
    /// Caller group claims captured at admission for launch-time Cedar re-authorization (R2 §2.4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub principal_groups: Vec<String>,
}

/// Captured execution outcome persisted onto `tasks.result` when a command task
/// finishes (§8.6).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandTaskOutcome {
    /// Process exit code (a completed assertion may return a non-zero exit).
    pub exit_code: i32,
    /// Name of the `SandboxClass` that executed this command.
    pub class: String,
    /// Actual pinned container image digest executed.
    pub image: String,
    /// Captured `resultPath` relative to the writable output directory.
    pub result_path: String,
    /// Lowercase SHA-256 hex digest of the captured `resultPath` bytes, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_digest: Option<String>,
    /// Byte length of the captured `resultPath` file (<= 64 KiB), when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_bytes: Option<u64>,
    /// Parsed JSON value (or UTF-8 string) from `resultPath`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Bounded diagnostic stderr excerpt, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_path_rejects_absolute_traversal_and_control_chars() {
        assert!(validate_result_path("result.json").is_ok());
        assert!(validate_result_path("out/assertion.json").is_ok());
        assert!(validate_result_path("").is_err());
        assert!(validate_result_path("/etc/passwd").is_err());
        assert!(validate_result_path("../escape.json").is_err());
        assert!(validate_result_path("a/../b.json").is_err());
        assert!(validate_result_path("a/./b.json").is_err());
        assert!(validate_result_path("a/b/").is_err());
        assert!(validate_result_path("a\\b.json").is_err());
        assert!(validate_result_path("a\0b.json").is_err());
    }

    #[test]
    fn assignment_uuid_validation() {
        assert!(validate_assignment_uuid("11111111-2222-4333-8444-555555555555").is_ok());
        assert!(validate_assignment_uuid("not-a-uuid").is_err());
        assert!(validate_assignment_uuid("11111111-2222-4333-8444-55555555555z").is_err());
    }
}
