//! The volume identity is outside all member-writable directories.
use std::io;
use std::path::Path;

/// A slot's original binding, not the generation of a release attempt.
#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Marker {
    /// Pod sandbox.
    pub sandbox: String,
    /// Container index.
    pub slot: i32,
    /// Generation at preparation.
    pub binding: i64,
}

/// Only the server invokes this operation. Never follow an existing link.
pub fn install(path: &Path, marker: &Marker) -> io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("new");
    match std::fs::remove_file(&tmp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = std::fs::File::create_new(&tmp)?;
    file.write_all(&serde_json::to_vec(marker)?)?;
    std::fs::rename(tmp, path)
}

/// Missing or malformed identity means loss. An I/O failure is not proof.
pub fn matches(path: &Path, expected: &Marker) -> io::Result<bool> {
    match std::fs::read(path) {
        Ok(bytes) => {
            Ok(serde_json::from_slice::<Marker>(&bytes).is_ok_and(|actual| actual == *expected))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}
/// A hint until the server confirms it without member code.
pub const LOST: i32 = 196;
/// File on the volume, outside work, home and jobs.
pub const PATH: &str = "/workspace/.daimyo-slot";

/// Usage printed by pre-marker binaries on an unknown command.
pub const LEGACY_USAGE: &str = "usage:
  daimyo-exec install <dest>
  daimyo-exec init
  daimyo-exec probe
  daimyo-exec shell --work <dir> [--rw <dir>]... [--read-only] [--home <dir>]
                    [--cwd <rel>] [--nix-develop] [--timeout-ms <n>] -- <script>
  daimyo-exec op --work <dir> [--rw <dir>]... [--read-only]   (JSON request on stdin)
  daimyo-exec target --work <dir> [--rw <dir>]... [--read-only]   (JSON target request on stdin)
  daimyo-exec start-job --jobs-dir <dir> --work <dir> [--rw <dir>]... [--read-only] [--home <dir>] [--nix-develop]   (JSON Request::Start on stdin)
  daimyo-exec read-job --jobs-dir <dir> --id <id> --cursor <n> [--wait-ms <n>] [--max-bytes <n>]
  daimyo-exec stop-job --jobs-dir <dir> --id <id>
  daimyo-exec supervise --job-dir <dir>
  daimyo-exec reset [--clean <dir>]...";
