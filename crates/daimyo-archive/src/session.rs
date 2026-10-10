//! Presigned GET and PUT URLs for a session's saved workspace (§11a.2).
//!
//! The sidecar uploads `workspace-<n>.tar.zst` with a PUT URL and the restore
//! init container downloads it with a GET URL. Neither holds S3 credentials;
//! both URLs expire after [`DEFAULT_PRESIGN_TTL`].

use std::time::Duration;

use object_store::path::Path;
use object_store::signer::Signer;
use url::Url;

use crate::error::{ArchiveError, Result};
use crate::store::ObjectStores;

/// How long a session workspace URL stays valid (§11a.2: 10 minutes).
pub const DEFAULT_PRESIGN_TTL: Duration = Duration::from_secs(10 * 60);

/// The largest saved session workspace the sidecar will upload (§17).
pub const MAX_WORKSPACE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Object key of snapshot `n` for one session.
///
/// `sessions/<project>/<agent>/<session_id>/workspace-<n>.tar.zst`.
pub fn session_workspace_key(project: &str, agent: &str, session_id: &str, n: u64) -> String {
    format!("sessions/{project}/{agent}/{session_id}/workspace-{n}.tar.zst")
}

/// Signs short-lived URLs for session workspace objects in one org bucket.
pub struct SessionWorkspace {
    stores: ObjectStores,
}

impl SessionWorkspace {
    /// Builds a signer over the shared endpoint and credentials.
    pub fn new(stores: ObjectStores) -> Self {
        Self { stores }
    }

    /// A presigned PUT for `key`, valid for `ttl` (default [`DEFAULT_PRESIGN_TTL`]).
    ///
    /// `key` must be a [`session_workspace_key`]. The URL is a single PUT: the
    /// sidecar spools the archive so the request has a known length.
    pub async fn presign_put(&self, bucket: &str, key: &str, ttl: Duration) -> Result<Url> {
        self.presign(bucket, key, ttl, http::Method::PUT).await
    }

    /// A presigned GET for `key`, valid for `ttl` (default [`DEFAULT_PRESIGN_TTL`]).
    pub async fn presign_get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<Url> {
        self.presign(bucket, key, ttl, http::Method::GET).await
    }

    /// A presigned URL for a key the caller has already validated (§11c.2).
    ///
    /// Unlike [`presign_put`](Self::presign_put), this does not restrict the
    /// key to a session workspace: the files API signs arbitrary org-bucket
    /// keys after its own prefix checks.
    pub async fn presign_key(
        &self,
        bucket: &str,
        key: &str,
        ttl: Duration,
        method: http::Method,
    ) -> Result<Url> {
        let store = self.stores.for_bucket(bucket)?;
        let ttl = if ttl.is_zero() {
            DEFAULT_PRESIGN_TTL
        } else {
            ttl
        };
        store
            .signed_url(method, &Path::from(key), ttl)
            .await
            .map_err(ArchiveError::Store)
    }

    async fn presign(
        &self,
        bucket: &str,
        key: &str,
        ttl: Duration,
        method: http::Method,
    ) -> Result<Url> {
        validate_key(key)?;
        let store = self.stores.for_bucket(bucket)?;
        let ttl = if ttl.is_zero() {
            DEFAULT_PRESIGN_TTL
        } else {
            ttl
        };
        store
            .signed_url(method, &Path::from(key), ttl)
            .await
            .map_err(ArchiveError::Store)
    }
}

/// Rejects a key that is not one session workspace object.
///
/// Each segment is a single path component (`[A-Za-z0-9._-]`, 1–128), so a
/// key cannot name another prefix or climb out of `sessions/`.
fn validate_key(key: &str) -> Result<()> {
    let mut parts = key.split('/');
    let ok = parts.next() == Some("sessions")
        && segment(parts.next())
        && segment(parts.next())
        && segment(parts.next())
        && parts.next().is_some_and(workspace_object)
        && parts.next().is_none();
    if ok {
        Ok(())
    } else {
        Err(ArchiveError::InvalidKey {
            key: key.to_owned(),
        })
    }
}

/// One path segment: no empty, no `.` or `..`, no slash (the split already
/// removed those), and only the artifact-name alphabet.
fn segment(part: Option<&str>) -> bool {
    let Some(part) = part else {
        return false;
    };
    !part.is_empty()
        && part != "."
        && part != ".."
        && part.len() <= 128
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// `workspace-<n>.tar.zst` with a decimal `n` and no leading zero.
fn workspace_object(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("workspace-") else {
        return false;
    };
    let Some(n) = rest.strip_suffix(".tar.zst") else {
        return false;
    };
    !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && (n == "0" || !n.starts_with('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_names_one_snapshot() {
        assert_eq!(
            session_workspace_key("marrow", "notes", "01JSESSION", 3),
            "sessions/marrow/notes/01JSESSION/workspace-3.tar.zst"
        );
    }

    #[test]
    fn a_key_outside_the_pattern_is_rejected() {
        for key in [
            "tasks/marrow/notes/01J/task.json",
            "sessions/../notes/01J/workspace-1.tar.zst",
            "sessions/marrow/notes/01J/workspace-01.tar.zst",
            "sessions/marrow/notes/01J/workspace-.tar.zst",
            "sessions/marrow/notes/01J/other.tar.zst",
            "sessions/marrow/notes/01J/workspace-1.tar.zst/extra",
            "sessions//notes/01J/workspace-1.tar.zst",
        ] {
            assert!(validate_key(key).is_err(), "{key} should be rejected");
        }
        assert!(validate_key("sessions/marrow/notes/01J/workspace-0.tar.zst").is_ok());
        assert!(validate_key("sessions/marrow/notes/01J/workspace-12.tar.zst").is_ok());
    }
}
