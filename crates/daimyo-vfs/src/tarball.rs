//! Tar helpers shared by targets and the journal backend.
//!
//! Targets exchange plain (uncompressed) tars of workspace-relative paths:
//! the shape a remote target streams over `exec` (`tar -c` / `tar -x`), and
//! the shape of a journal state archive before zstd (§8.7).

use std::io::Read;

use crate::error::{Result, VfsError};
use crate::filter::clean_relative;
use crate::version::{FileKind, FileMeta};

/// One file or link read from a tar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TarFile {
    /// Workspace-relative path.
    pub path: String,
    /// Its meta, computed from the bytes read.
    pub meta: FileMeta,
    /// The body of a regular file (empty for a link).
    pub body: Vec<u8>,
    /// Modification time from the header, seconds since the epoch.
    pub mtime: u64,
}

/// Reads every regular file and symlink of a tar from `reader`, computing
/// each one's meta from its bytes. `keep` selects the paths whose bodies are
/// retained; others are streamed past and not returned. Directories and
/// other entry types are skipped; a path that would leave the root fails.
pub fn read_tar<R: Read>(reader: R, mut keep: impl FnMut(&str) -> bool) -> Result<Vec<TarFile>> {
    let mut archive = tar::Archive::new(reader);
    let mut out = Vec::new();
    let entries = archive
        .entries()
        .map_err(|e| VfsError::io("reading a tar", e))?;
    for entry in entries {
        let mut entry = entry.map_err(|e| VfsError::io("reading a tar entry", e))?;
        let raw = entry
            .path()
            .map_err(|e| VfsError::io("reading a tar path", e))?
            .to_string_lossy()
            .into_owned();
        let kind = entry.header().entry_type();
        if kind.is_dir() {
            continue;
        }
        let path = match clean_relative(raw.trim_end_matches('/')) {
            Some(parts) => parts.join("/"),
            None => return Err(VfsError::PathEscape(raw)),
        };
        if !keep(&path) {
            std::io::copy(&mut entry, &mut std::io::sink())
                .map_err(|e| VfsError::io("skipping a tar entry", e))?;
            continue;
        }
        let mtime = entry.header().mtime().unwrap_or(0);
        if kind.is_symlink() {
            let target = entry
                .link_name()
                .map_err(|e| VfsError::io("reading a link target", e))?
                .map(|t| t.to_string_lossy().into_owned())
                .unwrap_or_default();
            out.push(TarFile {
                path,
                meta: FileMeta::symlink(&target),
                body: Vec::new(),
                mtime,
            });
        } else if kind.is_file() {
            let mode = entry.header().mode().unwrap_or(0o644);
            let mut body = Vec::with_capacity(entry.header().size().unwrap_or(0) as usize);
            entry
                .read_to_end(&mut body)
                .map_err(|e| VfsError::io("reading a tar body", e))?;
            out.push(TarFile {
                meta: FileMeta::file(&body, mode & 0o111 != 0),
                path,
                body,
                mtime,
            });
        }
        // Hard links, devices and FIFOs are not workspace content.
    }
    Ok(out)
}

/// Builds a plain tar of files and links.
pub struct TarWriter {
    builder: tar::Builder<Vec<u8>>,
}

impl Default for TarWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl TarWriter {
    /// An empty tar.
    pub fn new() -> TarWriter {
        let mut builder = tar::Builder::new(Vec::new());
        builder.mode(tar::HeaderMode::Deterministic);
        TarWriter { builder }
    }

    /// Appends `file`: a regular file with its body and execute bit, or a
    /// symlink to its target.
    pub fn append(&mut self, file: &TarFile) -> Result<()> {
        let mut header = tar::Header::new_gnu();
        header.set_mtime(file.mtime);
        header.set_uid(0);
        header.set_gid(0);
        match file.meta.kind {
            FileKind::File => {
                header.set_entry_type(tar::EntryType::Regular);
                header.set_mode(if file.meta.executable { 0o755 } else { 0o644 });
                header.set_size(file.body.len() as u64);
                self.builder
                    .append_data(&mut header, &file.path, file.body.as_slice())
                    .map_err(|e| VfsError::io(format!("archiving {}", file.path), e))
            }
            FileKind::Symlink => {
                header.set_entry_type(tar::EntryType::Symlink);
                header.set_mode(0o777);
                header.set_size(0);
                let target = file.meta.link.as_deref().unwrap_or_default();
                self.builder
                    .append_link(&mut header, &file.path, target)
                    .map_err(|e| VfsError::io(format!("archiving {}", file.path), e))
            }
        }
    }

    /// The finished tar.
    pub fn finish(self) -> Result<Vec<u8>> {
        self.builder
            .into_inner()
            .map_err(|e| VfsError::io("finishing a tar", e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_and_links_round_trip_with_their_meta() {
        let files = vec![
            TarFile {
                path: "bin/run".into(),
                meta: FileMeta::file(b"#!/bin/sh\n", true),
                body: b"#!/bin/sh\n".to_vec(),
                mtime: 7,
            },
            TarFile {
                path: "link".into(),
                meta: FileMeta::symlink("bin/run"),
                body: Vec::new(),
                mtime: 7,
            },
        ];
        let mut writer = TarWriter::new();
        for f in &files {
            writer.append(f).unwrap();
        }
        let bytes = writer.finish().unwrap();
        assert_eq!(read_tar(bytes.as_slice(), |_| true).unwrap(), files);
        let only = read_tar(bytes.as_slice(), |p| p == "link").unwrap();
        assert_eq!(only.len(), 1);
    }
}
