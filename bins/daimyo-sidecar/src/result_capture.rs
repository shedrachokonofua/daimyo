//! Bounded, no-symlink result file capture for durable command tasks (§8.6, 1.8).
//!
//! Invoked by `KataPodBackend::wait_command` via `pods/exec` (`daimyo-sidecar
//! read-result --dir /workspace/output --path <rel>`) after the command
//! container exits, while the `result-reader` container (`daimyo-sidecar hold`)
//! keeps `/workspace/output` mounted read-only until pod teardown.

use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use daimyo_types::command_task::{COMMAND_RESULT_MAX_BYTES, validate_result_path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::Error;

/// Structured JSON output written to stdout by `daimyo-sidecar read-result`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ResultCapture {
    /// Result file did not exist (valid missing measurement per §8.6).
    Missing,
    /// Regular result file captured within the 64 KiB bound with SHA-256 digest.
    Ok {
        /// Raw byte count (<= 64 KiB).
        bytes: u64,
        /// Lowercase SHA-256 hex digest of the raw file bytes.
        sha256: String,
        /// Lowercase hex encoding of the raw file bytes.
        hex: String,
    },
}

/// Reads `<dir>/<rel_path>` enforcing:
/// - `validate_result_path(rel_path)` (relative, no traversal/control chars),
/// - zero symlinks along every path component from `dir` to the target file,
/// - `O_NOFOLLOW` open + regular-file verification (`is_file()`),
/// - strict `<= COMMAND_RESULT_MAX_BYTES` (64 KiB) bound without truncation.
pub fn read_result_file(dir: &Path, rel_path: &str) -> Result<ResultCapture, String> {
    validate_result_path(rel_path)?;

    let root_meta = match std::fs::symlink_metadata(dir) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ResultCapture::Missing);
        }
        Err(err) => return Err(format!("stat output directory {}: {err}", dir.display())),
    };
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(format!(
            "output directory {} is not a real directory",
            dir.display()
        ));
    }

    let segments: Vec<&str> = rel_path.split('/').collect();
    let mut cur = dir.to_path_buf();
    for (idx, seg) in segments.iter().enumerate() {
        cur.push(seg);
        let meta = match std::fs::symlink_metadata(&cur) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ResultCapture::Missing);
            }
            Err(err) => return Err(format!("stat {}: {err}", cur.display())),
        };
        if meta.file_type().is_symlink() {
            return Err(format!(
                "resultPath {rel_path:?} traverses or targets a symlink"
            ));
        }
        let is_last = idx + 1 == segments.len();
        if is_last {
            if !meta.file_type().is_file() {
                return Err(format!("resultPath {rel_path:?} is not a regular file"));
            }
        } else if !meta.file_type().is_dir() {
            return Err(format!(
                "resultPath {rel_path:?} intermediate component {seg:?} is not a directory"
            ));
        }
    }

    // Open with O_NOFOLLOW to close any TOCTOU symlink swap on the leaf file.
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    let file = match opts.open(&cur) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ResultCapture::Missing);
        }
        Err(err) => return Err(format!("open resultPath {rel_path:?}: {err}")),
    };
    let meta = file
        .metadata()
        .map_err(|err| format!("fstat resultPath {rel_path:?}: {err}"))?;
    if !meta.file_type().is_file() {
        return Err(format!("resultPath {rel_path:?} is not a regular file"));
    }

    let mut buf = Vec::with_capacity((meta.len() as usize).min(COMMAND_RESULT_MAX_BYTES + 1));
    file.take((COMMAND_RESULT_MAX_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|err| format!("read resultPath {rel_path:?}: {err}"))?;
    if buf.len() > COMMAND_RESULT_MAX_BYTES {
        return Err(format!(
            "command result exceeded {COMMAND_RESULT_MAX_BYTES} byte limit"
        ));
    }

    let sha256 = hex::encode(Sha256::digest(&buf));
    Ok(ResultCapture::Ok {
        bytes: buf.len() as u64,
        sha256,
        hex: hex::encode(&buf),
    })
}

/// CLI entrypoint for `daimyo-sidecar read-result --dir <dir> --path <rel>`.
pub async fn read_result_command(args: &[String]) -> Result<(), Error> {
    let mut dir = PathBuf::from("/workspace/output");
    let mut rel_path: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--dir" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err(Error::ResultCapture("--dir requires a value".into()));
                };
                dir = PathBuf::from(val);
            }
            "--path" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err(Error::ResultCapture("--path requires a value".into()));
                };
                rel_path = Some(val.clone());
            }
            other => {
                return Err(Error::ResultCapture(format!(
                    "unknown read-result argument: {other}"
                )));
            }
        }
        i += 1;
    }
    let rel_path = rel_path.ok_or_else(|| Error::ResultCapture("--path is required".into()))?;
    let capture = read_result_file(&dir, &rel_path).map_err(Error::ResultCapture)?;
    let encoded = serde_json::to_string(&capture)
        .map_err(|err| Error::ResultCapture(format!("serialize result capture: {err}")))?;
    println!("{encoded}");
    Ok(())
}

/// CLI entrypoint for `daimyo-sidecar hold`: sleeps until SIGTERM/SIGINT so the
/// command pod's read-only `/workspace/output` container stays exec-reachable
/// after the `agent` container exits until the controller deletes the pod.
pub async fn hold_command() -> Result<(), Error> {
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|err| Error::ResultCapture(format!("install SIGTERM handler: {err}")))?;
    tokio::select! {
        _ = sigterm.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "daimyo-sidecar-result-test-{name}-{}",
            ulid::Ulid::generate()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn captures_regular_file_with_sha256_and_handles_missing() {
        let dir = temp_dir("ok");
        std::fs::create_dir_all(dir.join("nested")).unwrap();
        let body = br#"{"assertion":"passed","score":1}"#;
        std::fs::write(dir.join("nested/report.json"), body).unwrap();

        let cap = read_result_file(&dir, "nested/report.json").expect("capture succeeds");
        let expected_sha = hex::encode(Sha256::digest(body));
        assert_eq!(
            cap,
            ResultCapture::Ok {
                bytes: body.len() as u64,
                sha256: expected_sha,
                hex: hex::encode(body),
            }
        );

        let missing = read_result_file(&dir, "absent.json").expect("missing is valid");
        assert_eq!(missing, ResultCapture::Missing);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_oversize_symlinks_directories_and_traversal() {
        let dir = temp_dir("rejects");

        // > 64 KiB rejected without truncation.
        let oversize = vec![b'a'; COMMAND_RESULT_MAX_BYTES + 1];
        std::fs::write(dir.join("big.txt"), &oversize).unwrap();
        let err = read_result_file(&dir, "big.txt").expect_err("oversize must fail");
        assert!(err.contains("65536"), "unexpected error: {err}");

        // Exact 64 KiB boundary succeeds.
        let exact = vec![b'b'; COMMAND_RESULT_MAX_BYTES];
        std::fs::write(dir.join("exact.txt"), &exact).unwrap();
        assert!(matches!(
            read_result_file(&dir, "exact.txt").unwrap(),
            ResultCapture::Ok { bytes: 65536, .. }
        ));

        // Direct symlink rejected.
        let outside = temp_dir("outside");
        std::fs::write(outside.join("secret.txt"), b"secret").unwrap();
        std::os::unix::fs::symlink(outside.join("secret.txt"), dir.join("link.json")).unwrap();
        let err = read_result_file(&dir, "link.json").expect_err("symlink leaf must fail");
        assert!(err.contains("symlink"), "unexpected error: {err}");

        // Intermediate directory symlink rejected.
        std::os::unix::fs::symlink(&outside, dir.join("sublink")).unwrap();
        let err =
            read_result_file(&dir, "sublink/secret.txt").expect_err("symlink parent dir must fail");
        assert!(err.contains("symlink"), "unexpected error: {err}");

        // Directory target rejected.
        std::fs::create_dir_all(dir.join("adir")).unwrap();
        let err = read_result_file(&dir, "adir").expect_err("directory must fail");
        assert!(err.contains("regular file"), "unexpected error: {err}");

        // Traversal rejected.
        assert!(read_result_file(&dir, "../outside/secret.txt").is_err());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&outside);
    }
}
