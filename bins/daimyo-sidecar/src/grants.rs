//! Grants file the proxy re-reads when its mtime changes (X5).
//!
//! A renewal rewrites `/grants/grants.json` in place. Checking the mtime on
//! each proxied request is enough: the file is tiny, and a rewrite that lands
//! between requests is visible on the next one. A failed re-read keeps the
//! last good copy so a half-written Secret does not drop every grant. Grants
//! built in memory (`daimyo-sidecar conformance`) have no file and stay fixed.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use daimyo_types::grants::GrantsFile;
use daimyo_types::workload::Workload;

/// The grants the proxy is currently enforcing, refreshed from disk.
pub struct GrantsWatch {
    /// The grants file; `None` for fixed in-memory grants.
    path: Option<PathBuf>,
    /// The pod's workload identity; a renewal never changes it.
    workload: Workload,
    state: Mutex<Loaded>,
}

struct Loaded {
    grants: GrantsFile,
    /// Bytes of the last good read, so a rewrite is detected even when the
    /// filesystem mtime does not move.
    bytes: Vec<u8>,
    /// How many times the grants changed; the policy watch rebuilds its
    /// compiled CEL rules when it moves (§9.4).
    generation: u64,
}

impl GrantsWatch {
    /// Watches `path`, which is where the sidecar loaded its grants from;
    /// `None` keeps `grants` fixed.
    pub fn new(path: Option<PathBuf>, grants: GrantsFile) -> Self {
        let bytes = path
            .as_deref()
            .and_then(|path| std::fs::read(path).ok())
            .unwrap_or_default();
        Self {
            path,
            workload: grants.workload.clone(),
            state: Mutex::new(Loaded {
                grants,
                bytes,
                generation: 0,
            }),
        }
    }

    /// The workload these grants belong to.
    pub fn workload(&self) -> &Workload {
        &self.workload
    }

    /// The file this watch re-reads; `None` for fixed grants.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// How many times the grants changed since the sidecar started: the
    /// policy watch rebuilds when it moves (§9.4).
    pub fn generation(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .generation
    }

    /// The grants to enforce for this request.
    ///
    /// Re-reads the file when its bytes differ from the loaded copy. A read
    /// or parse failure is logged and the previous grants stay in force; the
    /// bad bytes are remembered so the same failure is not re-parsed. Fixed
    /// grants are returned as they are.
    pub fn current(&self) -> GrantsFile {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(path) = self.path.as_deref() else {
            return state.grants.clone();
        };
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "keeping previous grants");
                return state.grants.clone();
            }
        };
        if bytes == state.bytes {
            return state.grants.clone();
        }
        match serde_json::from_slice::<GrantsFile>(&bytes) {
            Ok(grants) => {
                tracing::info!(path = %path.display(), "reloaded grants");
                state.grants = grants;
                state.bytes = bytes;
                state.generation += 1;
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "keeping previous grants");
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
            r#"{{"workload":{{"kind":"task","id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}},"grants":[{{"kind":"model","name":"primary","upstream":"http://127.0.0.1:9","token":"{token}"}}]}}"#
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
        let watch = GrantsWatch::new(Some(path.clone()), loaded);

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

    #[test]
    fn fixed_grants_need_no_file() {
        let loaded: GrantsFile = serde_json::from_str(&file("fixed-token")).unwrap();
        let watch = GrantsWatch::new(None, loaded);
        assert!(watch.path().is_none());
        assert_eq!(token_of(&watch.current()), "fixed-token");
    }
}
