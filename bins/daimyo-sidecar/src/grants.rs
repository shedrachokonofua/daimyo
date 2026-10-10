//! Grants file the proxy re-reads when its mtime changes (X5).
//!
//! A renewal rewrites `/grants/grants.json` in place. Checking the mtime on
//! each proxied request is enough: the file is tiny, and a rewrite that lands
//! between requests is visible on the next one. A failed re-read keeps the
//! last good copy so a half-written Secret does not drop every grant.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use daimyo_types::grants::GrantsFile;
use daimyo_types::ids::TaskId;

/// The grants the proxy is currently enforcing, refreshed from disk.
pub struct GrantsWatch {
    path: PathBuf,
    /// The pod's task; a renewal never changes it.
    task: TaskId,
    state: Mutex<Loaded>,
}

struct Loaded {
    grants: GrantsFile,
    /// Bytes of the last good read, so a rewrite is detected even when the
    /// filesystem mtime does not move.
    bytes: Vec<u8>,
}

impl GrantsWatch {
    /// Watches `path`, which is where the sidecar loaded its grants from.
    pub fn new(path: PathBuf, grants: GrantsFile) -> Self {
        let bytes = std::fs::read(&path).unwrap_or_default();
        Self {
            path,
            task: grants.task.clone(),
            state: Mutex::new(Loaded { grants, bytes }),
        }
    }

    /// The task these grants belong to.
    pub fn task(&self) -> &TaskId {
        &self.task
    }

    /// The file this watch re-reads.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The grants to enforce for this request.
    ///
    /// Re-reads the file when its bytes differ from the loaded copy. A read
    /// or parse failure is logged and the previous grants stay in force; the
    /// bad bytes are remembered so the same failure is not re-parsed.
    pub fn current(&self) -> GrantsFile {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let bytes = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(path = %self.path.display(), %error, "keeping previous grants");
                return state.grants.clone();
            }
        };
        if bytes == state.bytes {
            return state.grants.clone();
        }
        match serde_json::from_slice::<GrantsFile>(&bytes) {
            Ok(grants) => {
                tracing::info!(path = %self.path.display(), "reloaded grants");
                state.grants = grants;
                state.bytes = bytes;
            }
            Err(error) => {
                tracing::warn!(path = %self.path.display(), %error, "keeping previous grants");
                state.bytes = bytes;
            }
        }
        state.grants.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(token: &str) -> String {
        format!(
            r#"{{"task":"01ARZ3NDEKTSV4RRFFQ69G5FAV","grants":[{{"kind":"model","name":"primary","upstream":"http://127.0.0.1:9","token":"{token}"}}]}}"#
        )
    }

    fn token_of(grants: &GrantsFile) -> String {
        match &grants.grants[0] {
            daimyo_types::grants::IssuedGrant::Model { token, .. } => token.expose().to_owned(),
            _ => panic!("expected a model grant"),
        }
    }

    #[test]
    fn a_rewritten_file_is_picked_up() {
        let dir = std::env::temp_dir().join(format!("daimyo-grants-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("grants.json");
        std::fs::write(&path, file("first-token")).unwrap();
        let loaded: GrantsFile = serde_json::from_str(&file("first-token")).unwrap();
        let watch = GrantsWatch::new(path.clone(), loaded);

        assert_eq!(token_of(&watch.current()), "first-token");
        // A same-content read does not replace the loaded grants.
        assert_eq!(token_of(&watch.current()), "first-token");

        std::fs::write(&path, file("renewed-token")).unwrap();
        assert_eq!(token_of(&watch.current()), "renewed-token");

        std::fs::write(&path, "not json").unwrap();
        assert_eq!(token_of(&watch.current()), "renewed-token");
        // The bad bytes are remembered, so a second read keeps the last good copy.
        assert_eq!(token_of(&watch.current()), "renewed-token");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
