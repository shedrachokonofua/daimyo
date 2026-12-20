//! In-memory reconstruction of a journaled workspace (§8.7).
//!
//! A walk over the manifest's newest state chain — base first, then each
//! increment, applying the deletions each archive's manifest entry
//! records — with a [`WorkspaceQuery`] saying what to keep: one file's
//! bytes, a listing's metadata, or the bodies under one directory. The
//! walk is the same replay the sidecar's `restore-journal` performs into
//! a directory, but proportional: entries the query does not select are
//! streamed past without buffering their bodies, so reading one small
//! file from a large workspace retains only that file. Readers (a cold
//! session's file routes, §11a) then serve the answer from the resulting
//! [`WorkspaceTree`] without starting a pod or touching disk.
use crate::archive::read_object;
use crate::error::{ArchiveError, Result};
use crate::journal::{Chain, Manifest};
use crate::store::ObjectStores;
use chrono::{DateTime, TimeZone, Utc};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;
/// Whether a listing entry is a file, a directory or a link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// A symbolic or hard link; its target is on the entry.
    Symlink,
}
/// One entry of a workspace listing.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceEntry {
    /// Workspace-relative path.
    pub path: String,
    /// `file`, `dir` or `symlink`.
    #[serde(rename = "type")]
    pub kind: EntryKind,
    /// Size in bytes; 0 for a directory or a link.
    pub size: u64,
    /// Last modification time, when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified: Option<DateTime<Utc>>,
    /// The link target, for a `symlink` entry whose header carried one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}
/// What one walk of the chain keeps (§11a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceQuery<'a> {
    /// Only `path`'s latest bytes (and its kind, for a directory or link
    /// at that path).
    File(&'a str),
    /// Metadata only (kind, size, modified, link target), for the entries
    /// a listing of `root` returns.
    Listing {
        /// Workspace-relative directory; `None` is the root.
        root: Option<&'a str>,
        /// The whole subtree instead of direct children only.
        recursive: bool,
    },
    /// Bodies (and metadata) only for paths under `root`; `None` is the
    /// whole tree.
    Archive(Option<&'a str>),
}
impl WorkspaceQuery<'_> {
    /// Whether the body of a regular file at `path` is retained.
    fn keeps_body(&self, path: &str) -> bool {
        match self {
            WorkspaceQuery::File(wanted) => path == *wanted,
            WorkspaceQuery::Listing { .. } => false,
            WorkspaceQuery::Archive(root) => under(path, *root),
        }
    }
    /// Whether the metadata of an entry at `path` is retained.
    ///
    /// Ancestors of a retained path are kept as directories, so a file
    /// query still knows its path names a directory (a descendant exists)
    /// and a listing knows its root exists.
    fn keeps_meta(&self, path: &str) -> bool {
        match self {
            WorkspaceQuery::File(wanted) => {
                path == *wanted
                    || wanted.starts_with(&format!("{path}/"))
                    || path.starts_with(&format!("{wanted}/"))
            }
            WorkspaceQuery::Listing { root, recursive } => {
                if !under_or_root(path, *root) {
                    // Ancestors of the root: kept so the root's own kind
                    // (and its existence, via a descendant) is known.
                    return root.is_some_and(|root| root.starts_with(&format!("{path}/")));
                }
                let Some(rest) = rest_under(path, *root) else {
                    return true; // the root itself
                };
                *recursive || !rest.contains('/')
            }
            WorkspaceQuery::Archive(root) => {
                under_or_root(path, *root)
                    || root.is_some_and(|root| root.starts_with(&format!("{path}/")))
            }
        }
    }
}
/// Whether `path` is `root` or under it (`None` root: everything).
fn under_or_root(path: &str, root: Option<&str>) -> bool {
    match root {
        None | Some("") => true,
        Some(root) => path == root || path.starts_with(&format!("{root}/")),
    }
}
/// Whether `path` is strictly under `root` (`None` root: everything).
fn under(path: &str, root: Option<&str>) -> bool {
    match root {
        None | Some("") => true,
        Some(root) => path.starts_with(&format!("{root}/")),
    }
}
/// `path` relative to `root` when strictly under it; `None` for the root.
fn rest_under<'a>(path: &'a str, root: Option<&str>) -> Option<&'a str> {
    match root {
        None | Some("") => Some(path),
        Some(root) => path.strip_prefix(&format!("{root}/")),
    }
}
/// One retained node: its kind and metadata, plus its bytes when the
/// query kept the body.
#[derive(Clone, Debug, PartialEq)]
struct Node {
    kind: EntryKind,
    size: u64,
    modified: Option<DateTime<Utc>>,
    target: Option<String>,
    bytes: Option<Vec<u8>>,
}
/// A workspace (or the selected part of one) walked from a journal chain.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkspaceTree {
    nodes: BTreeMap<String, Node>,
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
    /// The path names a link where a regular file was required.
    #[error("path {0} is a symlink, not a regular file")]
    NotFile(String),
    /// Building the tar of a directory failed.
    #[error("archive: {0}")]
    Archive(String),
}
/// The largest journal state object read into memory (the workspace cap, §17).
const MAX_STATE_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Walks the newest chain of `manifest` from `bucket`, keeping what
/// `query` selects.
///
/// Every archive is checked against its manifest SHA-256 before it is
/// applied, in chain order; a missing object, a hash mismatch or a corrupt
/// archive fails the read. The base is authoritative for its paths, each
/// increment overwrites the paths it carries, and the paths an increment
/// records as deleted are removed (a deleted directory removes its tree).
pub async fn query_workspace(
    stores: &ObjectStores,
    bucket: &str,
    manifest: &Manifest,
    query: &WorkspaceQuery<'_>,
) -> Result<WorkspaceTree> {
    let mut tree = WorkspaceTree::default();
    let Some(chain) = manifest.restore_chain() else {
        return Ok(tree);
    };
    apply_chain(stores, bucket, chain, query, &mut tree).await?;
    Ok(tree)
}
async fn apply_chain(
    stores: &ObjectStores,
    bucket: &str,
    chain: &Chain,
    query: &WorkspaceQuery<'_>,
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
        apply_archive(&bytes, query, tree)?;
        for deleted in &object.deleted {
            tree.remove(deleted);
        }
    }
    Ok(())
}
/// Applies one tar.zst state archive to `tree`, keeping what `query`
/// selects. Unselected bodies are discarded as the stream passes.
fn apply_archive(bytes: &[u8], query: &WorkspaceQuery<'_>, tree: &mut WorkspaceTree) -> Result<()> {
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
        let kind = if header.entry_type().is_dir() {
            EntryKind::Dir
        } else if header.entry_type().is_symlink() || header.entry_type().is_hard_link() {
            EntryKind::Symlink
        } else {
            EntryKind::File
        };
        if !query.keeps_meta(&relative) {
            // Stream past the body without buffering it.
            std::io::copy(&mut entry, &mut std::io::sink())
                .map_err(|err| ArchiveError::Config(format!("journal entry body: {err}")))?;
            continue;
        }
        let target = if kind == EntryKind::Symlink {
            entry
                .link_name()
                .map_err(|err| ArchiveError::Config(format!("journal link target: {err}")))?
                .map(|name| name.to_string_lossy().into_owned())
        } else {
            None
        };
        let bytes = if kind == EntryKind::File && query.keeps_body(&relative) {
            let mut bytes = Vec::with_capacity(header.size().unwrap_or(0) as usize);
            entry
                .read_to_end(&mut bytes)
                .map_err(|err| ArchiveError::Config(format!("journal entry body: {err}")))?;
            Some(bytes)
        } else {
            std::io::copy(&mut entry, &mut std::io::sink())
                .map_err(|err| ArchiveError::Config(format!("journal entry body: {err}")))?;
            None
        };
        tree.insert(
            relative,
            Node {
                kind,
                size: if kind == EntryKind::File {
                    header.size().unwrap_or(0)
                } else {
                    0
                },
                modified: modified_of(&header),
                target,
                bytes,
            },
        );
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
    /// One file's bytes, when `path` is a regular file whose body the
    /// query retained.
    pub fn file(&self, path: &str) -> Option<&[u8]> {
        self.nodes.get(path).and_then(|node| node.bytes.as_deref())
    }
    /// The kind at `path`, when the walk retained it.
    pub fn kind_of(&self, path: &str) -> Option<EntryKind> {
        self.nodes.get(path).map(|node| node.kind)
    }
    /// The link target at `path`, for a symlink whose header carried one.
    pub fn link_target(&self, path: &str) -> Option<&str> {
        self.nodes.get(path).and_then(|node| node.target.as_deref())
    }
    /// Whether `path` is a directory of the tree (the root always is).
    pub fn is_dir(&self, path: &str) -> bool {
        path.is_empty() || self.kind_of(path) == Some(EntryKind::Dir)
    }
    /// Total bytes of regular-file bodies the walk retained: the memory
    /// the query actually holds. A file query on a large workspace
    /// retains the one file; a listing retains none.
    pub fn retained_bytes(&self) -> usize {
        self.nodes
            .values()
            .filter_map(|node| node.bytes.as_ref())
            .map(Vec::len)
            .sum()
    }
    /// Removes `path`: a file or link outright, a directory with
    /// everything under it.
    pub fn remove(&mut self, path: &str) {
        let path = path.trim_matches('/');
        self.nodes.remove(path);
        let prefix = format!("{path}/");
        self.nodes.retain(|key, _| !key.starts_with(&prefix));
    }
    fn insert(&mut self, path: String, node: Node) {
        // Ancestors are directories (a later explicit entry for the same
        // path replaces the inferred one, in walk order).
        if let Some((parent, _)) = path.rsplit_once('/') {
            let mut current = String::new();
            for part in parent.split('/') {
                if !current.is_empty() {
                    current.push('/');
                }
                current.push_str(part);
                self.nodes.entry(current.clone()).or_insert_with(|| Node {
                    kind: EntryKind::Dir,
                    size: 0,
                    modified: None,
                    target: None,
                    bytes: None,
                });
            }
        }
        self.nodes.insert(path, node);
    }
    /// A tar of `relative` (or the whole tree), members relative to that
    /// directory — the shape the sandbox archive route streams (§10.1).
    /// Links are written back as symlink entries.
    pub fn archive(&self, relative: Option<&str>) -> std::result::Result<Vec<u8>, TreeError> {
        let root = relative.unwrap_or("");
        if !root.is_empty() {
            match self.kind_of(root) {
                Some(EntryKind::Dir) => {}
                Some(_) => return Err(TreeError::NotDirectory(root.to_owned())),
                None => return Err(TreeError::NotFound(root.to_owned())),
            }
        }
        let prefix = if root.is_empty() {
            String::new()
        } else {
            format!("{root}/")
        };
        let mut builder = tar::Builder::new(Vec::new());
        for (path, node) in &self.nodes {
            if path == root || !path.starts_with(&prefix) {
                continue;
            }
            let name = &path[prefix.len()..];
            let mut header = tar::Header::new_gnu();
            match node.kind {
                EntryKind::Dir => {
                    header.set_entry_type(tar::EntryType::Directory);
                    header.set_mode(0o755);
                    header.set_size(0);
                    builder
                        .append_data(&mut header, format!("{name}/"), std::io::empty())
                        .map_err(|err| TreeError::Archive(err.to_string()))?;
                }
                EntryKind::Symlink => {
                    header.set_entry_type(tar::EntryType::Symlink);
                    header.set_mode(0o777);
                    header.set_size(0);
                    if let Some(target) = &node.target {
                        header
                            .set_link_name(target)
                            .map_err(|err| TreeError::Archive(err.to_string()))?;
                    }
                    builder
                        .append_data(&mut header, name, std::io::empty())
                        .map_err(|err| TreeError::Archive(err.to_string()))?;
                }
                EntryKind::File => {
                    let bytes = node.bytes.as_deref().unwrap_or(&[]);
                    header.set_mode(0o644);
                    header.set_size(bytes.len() as u64);
                    if let Some(modified) = node.modified {
                        header.set_mtime(modified.timestamp().max(0) as u64);
                    }
                    builder
                        .append_data(&mut header, name, std::io::Cursor::new(bytes))
                        .map_err(|err| TreeError::Archive(err.to_string()))?;
                }
            }
        }
        builder
            .into_inner()
            .map_err(|err| TreeError::Archive(err.to_string()))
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
            match self.kind_of(root) {
                Some(EntryKind::Dir) => {}
                Some(_) => return Err(TreeError::NotDirectory(root.to_owned())),
                None => return Err(TreeError::NotFound(root.to_owned())),
            }
        }
        let prefix = if root.is_empty() {
            String::new()
        } else {
            format!("{root}/")
        };
        let mut entries = Vec::new();
        for (path, node) in &self.nodes {
            if path == root || !path.starts_with(&prefix) {
                continue;
            }
            let rest = &path[prefix.len()..];
            if !recursive && rest.contains('/') {
                continue;
            }
            entries.push(WorkspaceEntry {
                path: path.clone(),
                kind: node.kind,
                size: node.size,
                modified: node.modified,
                target: node.target.clone(),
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
        pack_entries(
            &files
                .iter()
                .map(|(path, bytes)| (*path, EntryKind::File, *bytes, None))
                .collect::<Vec<_>>(),
        )
    }

    /// Packs entries; a `Symlink` entry's bytes are ignored and its
    /// `target` becomes the link name.
    fn pack_entries(entries: &[(&str, EntryKind, &[u8], Option<&str>)]) -> Vec<u8> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        {
            let mut builder = tar::Builder::new(&mut encoder);
            for (path, kind, bytes, target) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_mtime(1_700_000_000);
                match kind {
                    EntryKind::Dir => {
                        header.set_entry_type(tar::EntryType::Directory);
                        header.set_mode(0o755);
                        header.set_size(0);
                        builder
                            .append_data(&mut header, format!("{path}/"), std::io::empty())
                            .unwrap();
                    }
                    EntryKind::Symlink => {
                        header.set_entry_type(tar::EntryType::Symlink);
                        header.set_mode(0o777);
                        header.set_size(0);
                        if let Some(target) = target {
                            header.set_link_name(target).unwrap();
                        }
                        builder
                            .append_data(&mut header, path, std::io::empty())
                            .unwrap();
                    }
                    EntryKind::File => {
                        header.set_mode(0o644);
                        header.set_size(bytes.len() as u64);
                        builder
                            .append_data(&mut header, path, std::io::Cursor::new(bytes))
                            .unwrap();
                    }
                }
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

    async fn write_journal(prefix: &str, objects: Vec<(String, Vec<u8>, Vec<String>)>) -> Manifest {
        let stores = ObjectStores::new(&StorageConfig::from_env());
        let mut states = Vec::new();
        for (name, bytes, deleted) in &objects {
            let key = format!("{prefix}state/{name}");
            crate::journal::write_object(&stores, BUCKET, &key, Bytes::from(bytes.clone()))
                .await
                .unwrap();
            states.push(state(&key, bytes, deleted.clone()));
        }
        let (base, increments) = states.split_first().expect("a base");
        let manifest = Manifest {
            version: crate::journal::MANIFEST_VERSION,
            last_sequence: 2,
            open_calls: None,
            segments: Vec::new(),
            chains: vec![Chain {
                generation: 1,
                base: base.clone(),
                increments: increments.to_vec(),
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

    /// The two-turn journal of the reconstruction tests: base, then an
    /// increment modifying keep.txt and deleting gone.txt.
    async fn journal(prefix: &str) -> Manifest {
        let base = pack(&[
            ("keep.txt", b"v1"),
            ("gone.txt", b"old"),
            ("dir/a.txt", b"a"),
        ]);
        let inc = pack(&[("keep.txt", b"v2-longer"), ("dir/b.txt", b"b")]);
        write_journal(
            prefix,
            vec![
                ("base-1.tar.zst".into(), base, Vec::new()),
                ("inc-1-1.tar.zst".into(), inc, vec!["gone.txt".to_owned()]),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn a_chain_reconstructs_the_latest_workspace() {
        let prefix = format!("sessions/test/{}/journal/", ulid::Ulid::generate());
        let manifest = journal(&prefix).await;
        let stores = ObjectStores::new(&StorageConfig::from_env());
        let tree = query_workspace(&stores, BUCKET, &manifest, &WorkspaceQuery::Archive(None))
            .await
            .unwrap();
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
        assert_eq!(tree.kind_of("gone.txt"), None);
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

    #[tokio::test]
    async fn a_file_query_retains_only_the_requested_file() {
        let prefix = format!("sessions/test/{}/journal/", ulid::Ulid::generate());
        let big = vec![7_u8; 256 * 1024];
        let base = pack_entries(&[
            ("big.bin", EntryKind::File, &big, None),
            ("dir/small.txt", EntryKind::File, b"hi", None),
            ("other.txt", EntryKind::File, b"other-bytes", None),
        ]);
        let inc = pack(&[("big.bin", b"big-v2")]);
        let manifest = write_journal(
            &prefix,
            vec![
                ("base-1.tar.zst".into(), base, Vec::new()),
                ("inc-1-1.tar.zst".into(), inc, Vec::new()),
            ],
        )
        .await;
        let stores = ObjectStores::new(&StorageConfig::from_env());

        // One small file: only its two bytes are retained, not the 256 KiB
        // neighbour (nor its 6-byte turn-2 replacement).
        let tree = query_workspace(
            &stores,
            BUCKET,
            &manifest,
            &WorkspaceQuery::File("dir/small.txt"),
        )
        .await
        .unwrap();
        assert_eq!(tree.file("dir/small.txt"), Some(b"hi".as_slice()));
        assert_eq!(tree.retained_bytes(), 2);
        assert_eq!(
            tree.file("big.bin"),
            None,
            "the large file was not retained"
        );
        assert_eq!(
            tree.kind_of("dir"),
            Some(EntryKind::Dir),
            "the requested path's parent is still known"
        );

        // The requested file itself, after its turn-2 overwrite.
        let tree = query_workspace(&stores, BUCKET, &manifest, &WorkspaceQuery::File("big.bin"))
            .await
            .unwrap();
        assert_eq!(tree.file("big.bin"), Some(b"big-v2".as_slice()));
        assert_eq!(tree.retained_bytes(), 6);

        // A listing retains no bodies at all, and keeps header sizes.
        let tree = query_workspace(
            &stores,
            BUCKET,
            &manifest,
            &WorkspaceQuery::Listing {
                root: None,
                recursive: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(tree.retained_bytes(), 0);
        let entries = tree.list(None, true).unwrap();
        let big_entry = entries.iter().find(|e| e.path == "big.bin").unwrap();
        assert_eq!(
            big_entry.size, 6,
            "the latest header's size, without its body"
        );

        // An archive of dir/ retains only dir/'s bodies.
        let tree = query_workspace(
            &stores,
            BUCKET,
            &manifest,
            &WorkspaceQuery::Archive(Some("dir")),
        )
        .await
        .unwrap();
        assert_eq!(tree.retained_bytes(), 2);
        assert_eq!(tree.file("dir/small.txt"), Some(b"hi".as_slice()));
    }

    #[tokio::test]
    async fn a_symlink_is_its_own_entry_and_not_a_file() {
        let prefix = format!("sessions/test/{}/journal/", ulid::Ulid::generate());
        let base = pack_entries(&[
            ("keep.txt", EntryKind::File, b"real", None),
            ("link.txt", EntryKind::Symlink, b"", Some("keep.txt")),
            ("dir", EntryKind::Dir, b"", None),
        ]);
        let manifest =
            write_journal(&prefix, vec![("base-1.tar.zst".into(), base, Vec::new())]).await;
        let stores = ObjectStores::new(&StorageConfig::from_env());
        let tree = query_workspace(
            &stores,
            BUCKET,
            &manifest,
            &WorkspaceQuery::Listing {
                root: None,
                recursive: true,
            },
        )
        .await
        .unwrap();
        let entries = tree.list(None, true).unwrap();
        let link = entries.iter().find(|e| e.path == "link.txt").unwrap();
        assert_eq!(link.kind, EntryKind::Symlink);
        assert_eq!(link.target.as_deref(), Some("keep.txt"));
        assert_eq!(link.size, 0);

        // A file query on the link retains no body and reports its kind,
        // so the caller answers the non-regular-file problem.
        let tree = query_workspace(
            &stores,
            BUCKET,
            &manifest,
            &WorkspaceQuery::File("link.txt"),
        )
        .await
        .unwrap();
        assert_eq!(tree.kind_of("link.txt"), Some(EntryKind::Symlink));
        assert_eq!(tree.link_target("link.txt"), Some("keep.txt"));
        assert_eq!(tree.file("link.txt"), None);
        assert_eq!(tree.retained_bytes(), 0);
    }
}
