//! In-memory reconstruction of a journaled workspace (§8.7).
//!
//! [`read_workspace`] replays the manifest's newest state chain — base
//! first, then each increment, applying the deletions each archive's
//! manifest entry records — into a [`WorkspaceTree`], the same replay the
//! sidecar's `restore-journal` performs into a directory. Readers (a cold
//! session's file routes, §11a) then serve one file, a tar of a directory
//! or a listing from the tree without starting a pod or touching disk.

use std::collections::BTreeMap;
use std::io::Read;

use chrono::{DateTime, TimeZone, Utc};
use sha2::{Digest, Sha256};

use crate::archive::read_object;
use crate::error::{ArchiveError, Result};
use crate::journal::{Chain, Manifest};
use crate::store::ObjectStores;

/// Whether a listing entry is a file or a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
}

/// One entry of a workspace listing.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceEntry {
    /// Workspace-relative path.
    pub path: String,
    /// `file` or `dir`.
    #[serde(rename = "type")]
    pub kind: EntryKind,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time, when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified: Option<DateTime<Utc>>,
}

/// One reconstructed file.
#[derive(Clone, Debug, PartialEq)]
pub struct TreeFile {
    /// The file bytes.
    pub bytes: Vec<u8>,
    /// Tar-recorded modification time, when the entry carried a valid one.
    pub modified: Option<DateTime<Utc>>,
}

/// A workspace reconstructed from a journal chain (§8.7).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkspaceTree {
    files: BTreeMap<String, TreeFile>,
    dirs: std::collections::BTreeSet<String>,
}

/// Why a tree lookup failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TreeError {
    /// No file or directory at the path.
    #[error("path {0} not found")]
    NotFound(String),
    /// The path names a file where a directory was required.
    #[error("path {0} is not a directory")]
    NotDirectory(String),
    /// The path names a directory where a file was required.
    #[error("path {0} is a directory")]
    IsDirectory(String),
    /// The path names a directory where a file was required (file reads).
    #[error("path {0} is not a file")]
    NotFile(String),
    /// Building the tar of a directory failed.
    #[error("archive: {0}")]
    Archive(String),
}

/// The largest journal state object read into memory (the workspace cap, §17).
const MAX_STATE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Reads the newest chain of `manifest` from `bucket` and reconstructs the
/// workspace it describes.
///
/// Every archive is checked against its manifest SHA-256 before it is
/// applied, in chain order; a missing object, a hash mismatch or a corrupt
/// archive fails the read. The base is authoritative for its paths, each
/// increment overwrites the paths it carries, and the paths an increment
/// records as deleted are removed (a deleted directory removes its tree).
pub async fn read_workspace(
    stores: &ObjectStores,
    bucket: &str,
    manifest: &Manifest,
) -> Result<WorkspaceTree> {
    let mut tree = WorkspaceTree::default();
    let Some(chain) = manifest.restore_chain() else {
        return Ok(tree);
    };
    apply_chain(stores, bucket, chain, &mut tree).await?;
    Ok(tree)
}

async fn apply_chain(
    stores: &ObjectStores,
    bucket: &str,
    chain: &Chain,
    tree: &mut WorkspaceTree,
) -> Result<()> {
    for object in std::iter::once(&chain.base).chain(chain.increments.iter()) {
        if object.bytes > MAX_STATE_BYTES {
            return Err(ArchiveError::Config(format!(
                "journal object {} exceeds the workspace cap",
                object.key
            )));
        }
        let bytes = read_object(stores, bucket, &object.key)
            .await?
            .ok_or_else(|| {
                ArchiveError::Config(format!("journal object {} is missing", object.key))
            })?;
        let digest = hex::encode(Sha256::digest(&bytes));
        if digest != object.sha256 {
            return Err(ArchiveError::Config(format!(
                "journal object {} hashed to {digest}, the manifest says {}",
                object.key, object.sha256
            )));
        }
        apply_archive(&bytes, tree)?;
        for deleted in &object.deleted {
            tree.remove(deleted);
        }
    }
    Ok(())
}

/// Applies one tar.zst state archive to `tree`.
fn apply_archive(bytes: &[u8], tree: &mut WorkspaceTree) -> Result<()> {
    let decoder = zstd::stream::read::Decoder::new(bytes)
        .map_err(|err| ArchiveError::Config(format!("journal archive is not zstd: {err}")))?;
    let mut archive = tar::Archive::new(decoder);
    let entries = archive
        .entries()
        .map_err(|err| ArchiveError::Config(format!("journal archive is not tar: {err}")))?;
    for entry in entries {
        let mut entry =
            entry.map_err(|err| ArchiveError::Config(format!("journal archive entry: {err}")))?;
        let raw = entry
            .path()
            .map_err(|err| ArchiveError::Config(format!("journal entry path: {err}")))?;
        let Some(relative) = safe_relative(&raw) else {
            continue;
        };
        if relative.is_empty() {
            continue;
        }
        let header = entry.header().clone();
        if header.entry_type().is_dir() {
            tree.insert_dir(&relative);
        } else if header.entry_type().is_symlink() || header.entry_type().is_hard_link() {
            // A link carries no bytes of its own; the routes serve regular
            // files, so a link is recorded as an empty file at its path.
            // (A restore extracts the link itself; see the sidecar.)
            tree.insert_file(
                relative,
                TreeFile {
                    bytes: Vec::new(),
                    modified: modified_of(&header),
                },
            );
        } else {
            let mut bytes = Vec::with_capacity(header.size().unwrap_or(0) as usize);
            entry
                .read_to_end(&mut bytes)
                .map_err(|err| ArchiveError::Config(format!("journal entry body: {err}")))?;
            tree.insert_file(
                relative,
                TreeFile {
                    bytes,
                    modified: modified_of(&header),
                },
            );
        }
    }
    Ok(())
}

/// A tar entry's path as a workspace-relative path, or `None` when it
/// would escape the workspace (`..`, absolute).
fn safe_relative(path: &std::path::Path) -> Option<String> {
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            std::path::Component::Normal(part) => {
                parts.push(part.to_string_lossy().into_owned());
            }
            std::path::Component::CurDir => {}
            _ => return None,
        }
    }
    Some(parts.join("/"))
}

fn modified_of(header: &tar::Header) -> Option<DateTime<Utc>> {
    header
        .mtime()
        .ok()
        .and_then(|secs| i64::try_from(secs).ok())
        .and_then(|secs| Utc.timestamp_opt(secs, 0).single())
}

impl WorkspaceTree {
    /// One file's bytes, when `path` is a file of the tree.
    pub fn file(&self, path: &str) -> Option<&[u8]> {
        self.files.get(path).map(|file| file.bytes.as_slice())
    }

    /// Whether `path` is a directory of the tree (the root always is).
    pub fn is_dir(&self, path: &str) -> bool {
        path.is_empty() || self.dirs.contains(path)
    }

    /// Removes `path`: a file outright, a directory with everything under it.
    pub fn remove(&mut self, path: &str) {
        let path = path.trim_matches('/');
        self.files.remove(path);
        self.dirs.remove(path);
        let prefix = format!("{path}/");
        self.files.retain(|key, _| !key.starts_with(&prefix));
        self.dirs.retain(|key| !key.starts_with(&prefix));
    }

    fn insert_dir(&mut self, path: &str) {
        self.add_parents(path);
        self.dirs.insert(path.to_owned());
    }

    fn insert_file(&mut self, path: String, file: TreeFile) {
        if let Some((parent, _)) = path.rsplit_once('/') {
            self.add_parents(parent);
            self.dirs.insert(parent.to_owned());
        }
        self.dirs.remove(&path);
        self.files.insert(path, file);
    }

    fn add_parents(&mut self, path: &str) {
        let mut current = String::new();
        for part in path.split('/') {
            if !current.is_empty() {
                current.push('/');
            }
            current.push_str(part);
            self.dirs.insert(current.clone());
        }
    }

    /// A tar of `relative` (or the whole tree), members relative to that
    /// directory — the shape the sandbox archive route streams (§10.1).
    pub fn archive(&self, relative: Option<&str>) -> std::result::Result<Vec<u8>, TreeError> {
        let root = relative.unwrap_or("");
        if !root.is_empty() {
            if self.files.contains_key(root) {
                return Err(TreeError::NotDirectory(root.to_owned()));
            }
            if !self.dirs.contains(root) {
                return Err(TreeError::NotFound(root.to_owned()));
            }
        }
        let prefix = if root.is_empty() {
            String::new()
        } else {
            format!("{root}/")
        };
        let mut builder = tar::Builder::new(Vec::new());
        // Directory entries first, so extractors create them before files.
        for dir in &self.dirs {
            if dir == root || !dir.starts_with(&prefix) {
                continue;
            }
            let name = &dir[prefix.len()..];
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Directory);
            header.set_mode(0o755);
            header.set_size(0);
            builder
                .append_data(&mut header, format!("{name}/"), std::io::empty())
                .map_err(|err| TreeError::Archive(err.to_string()))?;
        }
        for (path, file) in &self.files {
            if !path.starts_with(&prefix) {
                continue;
            }
            let name = &path[prefix.len()..];
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(file.bytes.len() as u64);
            if let Some(modified) = file.modified {
                header.set_mtime(modified.timestamp().max(0) as u64);
            }
            builder
                .append_data(&mut header, name, std::io::Cursor::new(&file.bytes))
                .map_err(|err| TreeError::Archive(err.to_string()))?;
        }
        builder
            .into_inner()
            .map_err(|err| TreeError::NotFound(err.to_string()))
    }

    /// The entries under `relative` (or the root): direct children, or the
    /// whole subtree when `recursive`. Sorted by path.
    pub fn list(
        &self,
        relative: Option<&str>,
        recursive: bool,
    ) -> std::result::Result<Vec<WorkspaceEntry>, TreeError> {
        let root = relative.unwrap_or("");
        if !root.is_empty() {
            if self.files.contains_key(root) {
                return Err(TreeError::NotDirectory(root.to_owned()));
            }
            if !self.dirs.contains(root) {
                return Err(TreeError::NotFound(root.to_owned()));
            }
        }
        let prefix = if root.is_empty() {
            String::new()
        } else {
            format!("{root}/")
        };
        let mut entries = Vec::new();
        for dir in &self.dirs {
            if dir == root || !dir.starts_with(&prefix) {
                continue;
            }
            let rest = &dir[prefix.len()..];
            if !recursive && rest.contains('/') {
                continue;
            }
            entries.push(WorkspaceEntry {
                path: dir.clone(),
                kind: EntryKind::Dir,
                size: 0,
                modified: None,
            });
        }
        for (path, file) in &self.files {
            if !path.starts_with(&prefix) {
                continue;
            }
            let rest = &path[prefix.len()..];
            if !recursive && rest.contains('/') {
                continue;
            }
            entries.push(WorkspaceEntry {
                path: path.clone(),
                kind: EntryKind::File,
                size: file.bytes.len() as u64,
                modified: file.modified,
            });
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageConfig;
    use crate::journal::{Chain, MANIFEST_KEY, StateObject};
    use crate::store::ObjectStores;
    use bytes::Bytes;

    const BUCKET: &str = "daimyo-dev";

    fn pack(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        {
            let mut builder = tar::Builder::new(&mut encoder);
            for (path, bytes) in files {
                let mut header = tar::Header::new_gnu();
                header.set_mode(0o644);
                header.set_size(bytes.len() as u64);
                header.set_mtime(1_700_000_000);
                builder
                    .append_data(&mut header, path, std::io::Cursor::new(bytes))
                    .unwrap();
            }
            builder.finish().unwrap();
        }
        encoder.finish().unwrap()
    }

    fn state(key: &str, bytes: &[u8], deleted: Vec<String>) -> StateObject {
        StateObject {
            key: key.to_owned(),
            bytes: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            turn: None,
            deleted,
        }
    }

    /// Writes base+increment objects and the manifest into the dev bucket
    /// under a unique prefix, returning the manifest.
    async fn journal(prefix: &str) -> Manifest {
        let stores = ObjectStores::new(&StorageConfig::from_env());
        let base = pack(&[
            ("keep.txt", b"v1"),
            ("gone.txt", b"old"),
            ("dir/a.txt", b"a"),
        ]);
        let inc = pack(&[("keep.txt", b"v2-longer"), ("dir/b.txt", b"b")]);
        let base_key = format!("{prefix}state/base-1.tar.zst");
        let inc_key = format!("{prefix}state/inc-1-1.tar.zst");
        crate::journal::write_object(&stores, BUCKET, &base_key, Bytes::from(base.clone()))
            .await
            .unwrap();
        // Bytes is re-exported through the archive helpers' signatures; use
        // the object store write path directly for the second object.
        crate::journal::write_object(&stores, BUCKET, &inc_key, Bytes::from(inc.clone()))
            .await
            .unwrap();
        let manifest = Manifest {
            version: crate::journal::MANIFEST_VERSION,
            last_sequence: 2,
            segments: Vec::new(),
            chains: vec![Chain {
                generation: 1,
                base: state(&base_key, &base, Vec::new()),
                increments: vec![state(&inc_key, &inc, vec!["gone.txt".to_owned()])],
            }],
            updated: "2026-10-13T00:00:00Z".to_owned(),
        };
        crate::journal::write_object(
            &stores,
            BUCKET,
            &format!("{prefix}{MANIFEST_KEY}"),
            Bytes::from(serde_json::to_vec(&manifest).unwrap()),
        )
        .await
        .unwrap();
        manifest
    }

    #[tokio::test]
    async fn a_chain_reconstructs_the_latest_workspace() {
        let prefix = format!("sessions/test/{}/journal/", ulid::Ulid::generate());
        let manifest = journal(&prefix).await;
        let stores = ObjectStores::new(&StorageConfig::from_env());
        let tree = read_workspace(&stores, BUCKET, &manifest).await.unwrap();
        assert_eq!(
            tree.file("keep.txt"),
            Some(b"v2-longer".as_slice()),
            "the increment wins"
        );
        assert_eq!(
            tree.file("gone.txt"),
            None,
            "the recorded deletion is applied"
        );
        assert_eq!(tree.file("dir/a.txt"), Some(b"a".as_slice()));
        assert!(tree.is_dir("dir"));
        let entries = tree.list(None, true).unwrap();
        let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec!["dir", "dir/a.txt", "dir/b.txt", "keep.txt"]);
        let root = tree.list(None, false).unwrap();
        let root_paths: Vec<&str> = root.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(root_paths, vec!["dir", "keep.txt"]);
        let keep = entries.iter().find(|e| e.path == "keep.txt").unwrap();
        assert_eq!(keep.size, 9);
        assert!(keep.modified.is_some());
        // A tar of dir/ carries its files relative to dir/.
        let tar_bytes = tree.archive(Some("dir")).unwrap();
        let mut archive = tar::Archive::new(std::io::Cursor::new(tar_bytes));
        let names: Vec<String> = archive
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["a.txt", "b.txt"]);
        assert_eq!(
            tree.archive(Some("keep.txt")).unwrap_err(),
            TreeError::NotDirectory("keep.txt".to_owned())
        );
        assert_eq!(
            tree.archive(Some("missing")).unwrap_err(),
            TreeError::NotFound("missing".to_owned())
        );
    }
}
