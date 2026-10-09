//! Workspace paths: relative to `/workspace`, `..` and absolutes rejected (S4).

use crate::error::{Result, SandboxError};

/// The directory every sandbox file path is relative to (§10.1).
pub const WORKSPACE: &str = "/workspace";

/// Normalizes `path` into a `/workspace`-relative path the guest may touch.
///
/// Accepts `file`, `dir/file` and `./dir/file`; rejects anything absolute, empty,
/// or containing a `..` segment, because the guest resolves the path itself and
/// a `..` would escape the workspace. Returns the normalized relative form with
/// redundant `.` and duplicate separators removed.
pub fn normalize(path: &str) -> Result<String> {
    let path = path.trim();
    if path.is_empty() {
        return Err(invalid("path is empty"));
    }
    if path.starts_with('/') || path.starts_with('\\') {
        return Err(invalid("path must be relative to /workspace"));
    }
    let mut parts = Vec::new();
    for segment in path.split(['/', '\\']) {
        match segment {
            "" | "." => {}
            ".." => return Err(invalid("path must not contain '..'")),
            other if other.contains('\0') => return Err(invalid("path contains a null byte")),
            other => parts.push(other),
        }
    }
    if parts.is_empty() {
        return Err(invalid("path is empty"));
    }
    Ok(parts.join("/"))
}

/// The absolute guest path of a normalized relative path.
pub fn guest_path(relative: &str) -> String {
    format!("{WORKSPACE}/{relative}")
}

/// The directory holding an absolute guest path.
pub fn parent(guest: &str) -> String {
    match guest.rsplit_once('/') {
        Some((dir, _)) if !dir.is_empty() => dir.to_owned(),
        _ => "/".to_owned(),
    }
}

fn invalid(detail: &str) -> SandboxError {
    SandboxError::Invalid {
        detail: detail.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_paths_normalize() {
        assert_eq!(normalize("file").unwrap(), "file");
        assert_eq!(normalize("dir/file").unwrap(), "dir/file");
        assert_eq!(normalize("./dir//file").unwrap(), "dir/file");
        assert_eq!(normalize("dir/./file").unwrap(), "dir/file");
        assert_eq!(guest_path("dir/file"), "/workspace/dir/file");
    }

    #[test]
    fn escapes_are_rejected() {
        for path in [
            "../secret",
            "dir/../../etc/passwd",
            "/etc/passwd",
            "\\windows",
            "",
            ".",
            "..",
        ] {
            assert!(normalize(path).is_err(), "{path} must be rejected");
        }
    }
}
