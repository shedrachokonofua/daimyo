//! The server's materialization target in a member container (roadmap #42):
//! scan, put, remove and pull files under one directory of the work root,
//! with the semantics of `daimyo_vfs::LocalDir` (links are content and are
//! never followed; a file or link in the way of a parent is replaced).

use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::hashes::Hashes;
use crate::linux::{check_relative, confine};
use crate::proto::{Entry, EntryMeta, TargetReply, TargetRequest};

/// Serves one target operation under `work`. A scan takes the hashes of
/// unchanged files from `hashes`, when there are any.
pub fn serve(work: &Path, req: TargetRequest, hashes: Option<Hashes>) -> TargetReply {
    let result = match req {
        TargetRequest::Scan {
            root,
            skip_names,
            skip_paths,
        } => root_dir(work, &root, false)
            .and_then(|dir| scan(&dir, &skip_names, &skip_paths, hashes))
            .map(|(entries, read)| TargetReply::Tree {
                entries,
                read: Some(read),
            }),
        TargetRequest::Put { root, entries } => root_dir(work, &root, true)
            .and_then(|dir| put(&dir, &entries))
            .map(|()| TargetReply::Done),
        TargetRequest::Remove { root, paths } => root_dir(work, &root, false)
            .and_then(|dir| remove(&dir, &paths))
            .map(|()| TargetReply::Done),
        TargetRequest::Pull { root, paths } => root_dir(work, &root, false)
            .and_then(|dir| pull(&dir, &paths))
            .map(|entries| TargetReply::Entries { entries }),
    };
    result.unwrap_or_else(|message| TargetReply::Failed { message })
}

/// The target root: a real directory under the work root (created when
/// `create`), or the path where it would be.
fn root_dir(work: &Path, root: &str, create: bool) -> Result<PathBuf, String> {
    let dir = confine(work, root)?;
    if create {
        fs::create_dir_all(&dir).map_err(|e| format!("creating {root:?}: {e}"))?;
        // Created components cannot be links; recheck the whole path.
        let again = confine(work, root)?;
        if again != dir {
            return Err(format!("{root:?} moved while it was created"));
        }
    }
    match fs::symlink_metadata(&dir) {
        Ok(meta) if !meta.is_dir() => Err(format!("{root:?} is not a directory")),
        _ => Ok(dir),
    }
}

fn split(rel: &str) -> Result<Vec<&str>, String> {
    check_relative(rel)?;
    if rel.is_empty() {
        return Err("an entry needs a path".to_owned());
    }
    Ok(rel.split('/').collect())
}

fn hex(digest: &[u8]) -> String {
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn hash_file(path: &Path) -> io::Result<String> {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex(&hasher.finalize()))
}

fn skipped(rel: &str, name: &str, skip_names: &[String], skip_paths: &[String]) -> bool {
    skip_names.iter().any(|n| n == name)
        || skip_paths.iter().any(|p| {
            rel == p
                || rel
                    .strip_prefix(p.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        })
}

fn scan(
    root: &Path,
    skip_names: &[String],
    skip_paths: &[String],
    mut hashes: Option<Hashes>,
) -> Result<(Vec<EntryMeta>, u64), String> {
    let mut out = Vec::new();
    let mut read = 0;
    let mut pending = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, rel)) = pending.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("listing {rel:?}: {e}")),
        };
        for entry in entries {
            let entry = entry.map_err(|e| format!("listing {rel:?}: {e}"))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let child = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(format!("stat {child:?}: {e}")),
            };
            if meta.is_dir() {
                if !skipped(&child, &name, skip_names, skip_paths) {
                    pending.push((entry.path(), child));
                }
            } else if meta.file_type().is_symlink() {
                let target = fs::read_link(entry.path())
                    .map_err(|e| format!("reading link {child:?}: {e}"))?
                    .to_string_lossy()
                    .into_owned();
                out.push(EntryMeta {
                    path: child,
                    size: 0,
                    sha256: hex(&Sha256::digest(target.as_bytes())),
                    executable: false,
                    link: Some(target),
                });
            } else if meta.is_file() {
                let mut hash = |path: &Path| {
                    read += 1;
                    hash_file(path)
                };
                let sha256 = match hashes.as_mut() {
                    Some(hashes) => hashes.of(&child, &entry.path(), hash),
                    None => hash(&entry.path()),
                };
                let sha256 = match sha256 {
                    Ok(sha) => sha,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(format!("hashing {child:?}: {e}")),
                };
                out.push(EntryMeta {
                    path: child,
                    size: meta.len(),
                    sha256,
                    executable: meta.permissions().mode() & 0o111 != 0,
                    link: None,
                });
            }
        }
    }
    if let Some(hashes) = hashes {
        hashes.keep();
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok((out, read))
}

/// The directory holding the leaf of `parts`, each ancestor made a real
/// directory: a file or link in the way is replaced, never followed.
fn make_parent(root: &Path, parts: &[&str]) -> Result<PathBuf, String> {
    let mut dir = root.to_path_buf();
    for part in &parts[..parts.len() - 1] {
        dir.push(part);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                fs::remove_file(&dir).map_err(|e| format!("replacing {}: {e}", dir.display()))?;
                fs::create_dir(&dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
            }
            Err(e) => return Err(format!("stat {}: {e}", dir.display())),
        }
    }
    Ok(dir)
}

/// The existing parent of the leaf of `parts`, or `None` when an ancestor
/// is missing or not a real directory.
fn existing_parent(root: &Path, parts: &[&str]) -> Result<Option<PathBuf>, String> {
    let mut dir = root.to_path_buf();
    for part in &parts[..parts.len() - 1] {
        dir.push(part);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("stat {}: {e}", dir.display())),
        }
    }
    Ok(Some(dir))
}

fn clear(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => {
            fs::remove_dir_all(path).map_err(|e| format!("removing {}: {e}", path.display()))
        }
        Ok(_) => fs::remove_file(path).map_err(|e| format!("removing {}: {e}", path.display())),
        Err(_) => Ok(()),
    }
}

fn put(root: &Path, entries: &[Entry]) -> Result<(), String> {
    for entry in entries {
        let parts = split(&entry.path)?;
        let parent = make_parent(root, &parts)?;
        let leaf = parent.join(parts[parts.len() - 1]);
        let tmp = parent.join(format!(
            ".{}.daimyo-exec.{}",
            parts[parts.len() - 1],
            std::process::id()
        ));
        let _ = fs::remove_file(&tmp);
        let made = match &entry.link {
            Some(target) => std::os::unix::fs::symlink(target, &tmp),
            None => (|| {
                let mode = if entry.executable { 0o755 } else { 0o644 };
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(mode)
                    .custom_flags(libc::O_NOFOLLOW)
                    .open(&tmp)?;
                file.write_all(&entry.content)?;
                fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))
            })(),
        };
        made.map_err(|e| format!("writing {:?}: {e}", entry.path))?;
        if fs::symlink_metadata(&leaf).is_ok_and(|m| m.is_dir()) {
            clear(&leaf)?;
        }
        if let Err(e) = fs::rename(&tmp, &leaf) {
            let _ = fs::remove_file(&tmp);
            return Err(format!("writing {:?}: {e}", entry.path));
        }
    }
    Ok(())
}

fn remove(root: &Path, paths: &[String]) -> Result<(), String> {
    for rel in paths {
        let parts = split(rel)?;
        let Some(parent) = existing_parent(root, &parts)? else {
            continue;
        };
        let leaf = parent.join(parts[parts.len() - 1]);
        match fs::symlink_metadata(&leaf) {
            Ok(meta) if !meta.is_dir() => {
                fs::remove_file(&leaf).map_err(|e| format!("removing {rel:?}: {e}"))?;
            }
            _ => continue,
        }
        // Directories the removal left empty, up to the root.
        let mut dir = parent;
        while dir != root && fs::remove_dir(&dir).is_ok() {
            if !dir.pop() {
                break;
            }
        }
    }
    Ok(())
}

fn pull(root: &Path, paths: &[String]) -> Result<Vec<Entry>, String> {
    let mut out = Vec::new();
    for rel in paths {
        let parts = split(rel)?;
        let Some(parent) = existing_parent(root, &parts)? else {
            continue;
        };
        let leaf = parent.join(parts[parts.len() - 1]);
        let meta = match fs::symlink_metadata(&leaf) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("stat {rel:?}: {e}")),
        };
        if meta.file_type().is_symlink() {
            let target = fs::read_link(&leaf).map_err(|e| format!("reading link {rel:?}: {e}"))?;
            out.push(Entry {
                path: rel.clone(),
                content: Vec::new(),
                executable: false,
                link: Some(target.to_string_lossy().into_owned()),
            });
        } else if meta.is_file() {
            let mut content = Vec::with_capacity(meta.len() as usize);
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&leaf)
                .and_then(|mut f| f.read_to_end(&mut content))
                .map_err(|e| format!("reading {rel:?}: {e}"))?;
            out.push(Entry {
                path: rel.clone(),
                content,
                executable: meta.permissions().mode() & 0o111 != 0,
                link: None,
            });
        }
    }
    Ok(out)
}
