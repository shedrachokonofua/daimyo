//! Grants the proxy re-reads whenever their bytes change (X5).
//!
//! A renewal reaches a running pod through `daimyo-sidecar install-grants`,
//! which the engine execs into the sidecar with the new file on stdin, once
//! `read-grants` told it which bytes are in force. The command replaces
//! `<live dir>/grants.json` only if those bytes are still current, under a
//! lock ([`crate::install_grants`]), on a `medium: Memory` emptyDir. The
//! Secret mount at `/grants/grants.json` is patched afterwards so a relaunch
//! sees the current file, but a Kata guest does not reliably propagate Secret
//! updates to a running pod, so the live copy wins whenever it exists. Each
//! proxied request
//! re-reads the file: it is tiny, and a rewrite that lands between requests
//! is visible on the next one. A failed re-read keeps the last good copy so a
//! half-written file does not drop every grant. Grants built in memory
//! (`daimyo-sidecar conformance`) have no file and stay fixed.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use daimyo_types::grants::GrantsFile;
use daimyo_types::workload::Workload;

/// Default directory of the live grants copy: the sidecar-only in-memory
/// emptyDir the launcher mounts.
pub const DEFAULT_LIVE_DIR: &str = "/grants-live";

/// Environment variable overriding [`DEFAULT_LIVE_DIR`].
pub const LIVE_DIR_ENV: &str = "DAIMYO_SIDECAR_GRANTS_LIVE";

/// File name of the grants inside both the Secret mount and the live directory.
pub const GRANTS_FILE_NAME: &str = "grants.json";

/// `DAIMYO_SIDECAR_GRANTS_LIVE`, else [`DEFAULT_LIVE_DIR`].
pub fn live_dir() -> PathBuf {
    std::env::var_os(LIVE_DIR_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_LIVE_DIR))
}

/// The live grants file inside the directory [`live_dir`] names.
pub fn live_file() -> PathBuf {
    live_dir().join(GRANTS_FILE_NAME)
}

/// Which copy of the grants a read came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// The copy `install-grants` wrote.
    Live,
    /// The Secret mount.
    Mounted,
}

impl Source {
    /// A stable name for logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Mounted => "mounted",
        }
    }
}

/// Reads the grants file to enforce: the `live` copy when it exists, else the
/// `mounted` one. A missing live copy is normal (nothing was renewed since the
/// pod started); any other live read failure is returned as is rather than
/// falling back to a Secret that is older than the live copy.
pub fn read_current(mounted: &Path, live: Option<&Path>) -> (Source, std::io::Result<Vec<u8>>) {
    if let Some(live) = live {
        match std::fs::read(live) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            read => return (Source::Live, read),
        }
    }
    (Source::Mounted, std::fs::read(mounted))
}

/// The grants the proxy is currently enforcing, refreshed from disk.
pub struct GrantsWatch {
    /// The grants file; `None` for fixed in-memory grants.
    path: Option<PathBuf>,
    /// The live copy preferred over `path` when present.
    live: Option<PathBuf>,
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
    /// `None` keeps `grants` fixed. No live copy is consulted.
    pub fn new(path: Option<PathBuf>, grants: GrantsFile) -> Self {
        Self::with_live(path, None, grants)
    }

    /// [`new`](Self::new) that prefers the `live` copy over `path` whenever it
    /// exists (see the module docs).
    pub fn with_live(path: Option<PathBuf>, live: Option<PathBuf>, grants: GrantsFile) -> Self {
        let bytes = path
            .as_deref()
            .and_then(|path| read_current(path, live.as_deref()).1.ok())
            .unwrap_or_default();
        Self {
            path,
            live,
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
    /// Re-reads the file when its bytes differ from the loaded copy: the live
    /// copy when one exists, else the mounted Secret file. A read or parse
    /// failure is logged and the previous grants stay in force; the bad bytes
    /// are remembered so the same failure is not re-parsed. Fixed grants are
    /// returned as they are.
    pub fn current(&self) -> GrantsFile {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(path) = self.path.as_deref() else {
            return state.grants.clone();
        };
        let (source, read) = read_current(path, self.live.as_deref());
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(source = source.as_str(), %error, "keeping previous grants");
                return state.grants.clone();
            }
        };
        if bytes == state.bytes {
            return state.grants.clone();
        }
        match serde_json::from_slice::<GrantsFile>(&bytes) {
            Ok(grants) => {
                tracing::info!(source = source.as_str(), "reloaded grants");
                state.grants = grants;
                state.bytes = bytes;
                state.generation += 1;
            }
            Err(error) => {
                tracing::warn!(source = source.as_str(), %error, "keeping previous grants");
                state.bytes = bytes;
            }
        }
        state.grants.clone()
    }

    /// Refreshes the grants file from disk and returns the SHA-256 hex digest
    /// of the bytes currently enforced.
    pub fn current_sha256(&self) -> String {
        let grants = self.current();
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.bytes.is_empty() {
            crate::install_grants::sha256_hex(&state.bytes)
        } else {
            let serialized = serde_json::to_vec(&grants).unwrap_or_default();
            crate::install_grants::sha256_hex(&serialized)
        }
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
