//! tar + zstd of a workspace directory, and the inverse (§11a.2).
//!
//! Packing writes the archive to a spool file so the upload has a known
//! length. Unpacking refuses any entry whose path would leave the destination:
//! absolute paths, `..`, and links (including link targets) that resolve
//! outside it.

use std::fs::File;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::error::Error;

/// Hard cap on a saved workspace (§17). Checked while packing, before upload.
pub const MAX_ARCHIVE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Bytes and digest of one packed workspace.
#[derive(Debug)]
pub struct Packed {
    /// The spool file holding the tar.zst. Removed by [`Packed::remove`].
    pub path: PathBuf,
    /// Size of the archive object, in bytes.
    pub bytes: u64,
    /// Lowercase hex SHA-256 of the archive bytes.
    pub sha256: String,
}

impl Packed {
    /// Deletes the spool file. Idempotent.
    pub fn remove(&self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Packs `workspace` into a zstd-compressed tar under `spool_dir`.
///
/// Returns [`Error::TooLarge`] once the tree crosses [`MAX_ARCHIVE_BYTES`];
/// no spool file is created, so nothing is left to upload.
pub fn pack(workspace: &Path, spool_dir: &Path) -> Result<Packed, Error> {
    let bytes = dir_bytes(workspace)?;
    if bytes > MAX_ARCHIVE_BYTES {
        return Err(Error::TooLarge);
    }
    std::fs::create_dir_all(spool_dir).map_err(|source| Error::Io {
        context: "creating the snapshot spool directory".to_owned(),
        source,
    })?;
    let spool = spool_dir.join(format!("snapshot-{}.tar.zst", std::process::id()));
    let file = File::create(&spool).map_err(|source| Error::Io {
        context: format!("creating {}", spool.display()),
        source,
    })?;
    let result = pack_into(workspace, file);
    match result {
        Ok((written, sha256)) => Ok(Packed {
            path: spool,
            bytes: written,
            sha256,
        }),
        Err(error) => {
            let _ = std::fs::remove_file(&spool);
            Err(error)
        }
    }
}

/// Sums regular-file sizes under `workspace`, stopping past [`MAX_ARCHIVE_BYTES`].
///
/// Symlinks are not followed. The tar overhead is small next to the 5 GiB cap,
/// so a tree under the cap cannot produce an archive over it.
fn dir_bytes(workspace: &Path) -> Result<u64, Error> {
    let mut total = 0_u64;
    let mut pending = vec![workspace.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = std::fs::read_dir(&dir).map_err(|source| Error::Io {
            context: format!("reading {}", dir.display()),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| Error::Io {
                context: format!("reading {}", dir.display()),
                source,
            })?;
            let meta = entry.metadata().map_err(|source| Error::Io {
                context: format!("statting {}", entry.path().display()),
                source,
            })?;
            if meta.is_dir() {
                pending.push(entry.path());
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
                if total > MAX_ARCHIVE_BYTES {
                    return Err(Error::TooLarge);
                }
            }
        }
    }
    Ok(total)
}

/// Writes the archive to `file`, hashing and counting as it goes.
fn pack_into(workspace: &Path, file: File) -> Result<(u64, String), Error> {
    let hashing = HashingWriter::new(file);
    let mut encoder =
        zstd::stream::write::Encoder::new(hashing, 3).map_err(|source| Error::Io {
            context: "starting zstd".to_owned(),
            source,
        })?;
    {
        let mut builder = tar::Builder::new(&mut encoder);
        builder.follow_symlinks(false);
        builder
            .append_dir_all(".", workspace)
            .map_err(|source| Error::Io {
                context: format!("archiving {}", workspace.display()),
                source,
            })?;
        builder.finish().map_err(|source| Error::Io {
            context: "finishing the tar archive".to_owned(),
            source,
        })?;
    }
    let hashing = encoder.finish().map_err(|source| Error::Io {
        context: "finishing zstd".to_owned(),
        source,
    })?;
    hashing.finish()
}

/// Extracts a tar.zst from `archive` into `dest`, preserving modes and links.
///
/// `dest` is created if missing; its own mode is left as it is, so the
/// archive's root entry (`./`) restores nothing. Every entry path and every
/// link target is resolved against `dest` and rejected when it would land
/// outside.
pub fn unpack(archive: &Path, dest: &Path) -> Result<(), Error> {
    std::fs::create_dir_all(dest).map_err(|source| Error::Io {
        context: format!("creating {}", dest.display()),
        source,
    })?;
    let dest = dest.canonicalize().map_err(|source| Error::Io {
        context: format!("resolving {}", dest.display()),
        source,
    })?;
    let file = File::open(archive).map_err(|source| Error::Io {
        context: format!("opening {}", archive.display()),
        source,
    })?;
    let decoder = zstd::stream::read::Decoder::new(file).map_err(|source| Error::Io {
        context: "opening the zstd archive".to_owned(),
        source,
    })?;
    let mut archive = tar::Archive::new(decoder);
    let entries = archive.entries().map_err(|source| Error::Io {
        context: "reading the tar archive".to_owned(),
        source,
    })?;
    for entry in entries {
        let mut entry = entry.map_err(|source| Error::Io {
            context: "reading a tar entry".to_owned(),
            source,
        })?;
        let raw = entry.path().map_err(|source| Error::Io {
            context: "reading a tar entry path".to_owned(),
            source,
        })?;
        let rel = safe_relative(&raw).map_err(|source| Error::PathEscape {
            entry: raw.display().to_string(),
            source,
        })?;
        // The `./` entry is the destination itself: the pod's `/workspace`
        // mount, whose owner and mode belong to the volume (an emptyDir the
        // sidecar's uid may not chmod). Only the entries under it are restored.
        if rel.as_os_str().is_empty() {
            if entry.header().entry_type().is_dir() {
                continue;
            }
            return Err(Error::PathEscape {
                entry: raw.display().to_string(),
                source: io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a non-directory entry names the destination",
                ),
            });
        }
        let target = dest.join(&rel);
        // `..` was already rejected; this catches a path that still escapes
        // once separators and prefixes are normalized.
        if !target.starts_with(&dest) {
            return Err(Error::PathEscape {
                entry: raw.display().to_string(),
                source: io::Error::new(io::ErrorKind::InvalidData, "entry escapes the destination"),
            });
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|source| Error::Io {
                context: format!("creating {}", parent.display()),
                source,
            })?;
        }
        let kind = entry.header().entry_type();
        if kind.is_symlink() || kind.is_hard_link() {
            let link = entry.link_name().map_err(|source| Error::Io {
                context: "reading a link target".to_owned(),
                source,
            })?;
            let Some(link) = link else {
                return Err(Error::PathEscape {
                    entry: raw.display().to_string(),
                    source: io::Error::new(io::ErrorKind::InvalidData, "link has no target"),
                });
            };
            ensure_link_stays(&dest, &target, &link)?;
            if kind.is_hard_link() {
                let linked =
                    resolve_link(&dest, &target, &link).map_err(|source| Error::PathEscape {
                        entry: raw.display().to_string(),
                        source,
                    })?;
                std::fs::hard_link(&linked, &target).map_err(|source| Error::Io {
                    context: format!("linking {}", target.display()),
                    source,
                })?;
            } else {
                symlink(&link, &target).map_err(|source| Error::Io {
                    context: format!("linking {}", target.display()),
                    source,
                })?;
            }
        } else if kind.is_dir() {
            std::fs::create_dir_all(&target).map_err(|source| Error::Io {
                context: format!("creating {}", target.display()),
                source,
            })?;
            apply_mode(&target, entry.header().mode().unwrap_or(0o755))?;
        } else {
            entry.unpack(&target).map_err(|source| Error::Io {
                context: format!("extracting {}", target.display()),
                source,
            })?;
        }
    }
    Ok(())
}

/// A relative path with no `..`, no absolute prefix, and no blank segments
/// that would let the entry climb out.
fn safe_relative(path: &Path) -> io::Result<PathBuf> {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                if part.is_empty() || part == "." || part == ".." {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "entry path escapes the destination",
                    ));
                }
                clean.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "entry path escapes the destination",
                ));
            }
        }
    }
    Ok(clean)
}

/// Rejects a link whose target, resolved from the link's directory, leaves `dest`.
fn ensure_link_stays(dest: &Path, link_path: &Path, target: &Path) -> Result<(), Error> {
    let resolved = resolve_link(dest, link_path, target).map_err(|source| Error::PathEscape {
        entry: link_path.display().to_string(),
        source,
    })?;
    if resolved.starts_with(dest) {
        Ok(())
    } else {
        Err(Error::PathEscape {
            entry: link_path.display().to_string(),
            source: io::Error::new(
                io::ErrorKind::InvalidData,
                "link target escapes the destination",
            ),
        })
    }
}

/// Joins a link target onto the link's parent and normalizes `.` and `..`.
fn resolve_link(dest: &Path, link_path: &Path, target: &Path) -> io::Result<PathBuf> {
    let base = link_path.parent().unwrap_or(dest);
    let mut out = if target.is_absolute() {
        PathBuf::new()
    } else {
        base.to_path_buf()
    };
    for component in target.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "link target escapes the destination",
                    ));
                }
            }
            Component::RootDir => out = PathBuf::from("/"),
            Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "link target escapes the destination",
                ));
            }
        }
    }
    Ok(out)
}

fn apply_mode(path: &Path, mode: u32) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).map_err(|source| {
        Error::Io {
            context: format!("setting the mode of {}", path.display()),
            source,
        }
    })
}

fn symlink(target: &Path, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

/// Counts and hashes every byte written, and stops at [`MAX_ARCHIVE_BYTES`].
pub(crate) struct HashingWriter<W> {
    inner: W,
    hash: Sha256,
    bytes: u64,
}

impl<W: Write> HashingWriter<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            hash: Sha256::new(),
            bytes: 0,
        }
    }

    pub(crate) fn finish(self) -> Result<(u64, String), Error> {
        Ok((self.bytes, hex::encode(self.hash.finalize())))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let next = self.bytes.saturating_add(buf.len() as u64);
        if next > MAX_ARCHIVE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "archive exceeds the 5 GiB cap",
            ));
        }
        let written = self.inner.write(buf)?;
        self.hash.update(&buf[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
