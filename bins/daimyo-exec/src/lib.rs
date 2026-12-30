//! `daimyo-exec`: the per-exec wrapper of member containers.
//!
//! A swarm sandbox pod runs one container per member of its roles (see
//! `daimyo-sandbox`'s swarm_sandbox module). An init container copies this static
//! binary into a read-only shared volume, so it works in any class image.
//! Every member command and file primitive runs through it:
//!
//! - `init` is the container's PID 1: it reaps orphans and exits on
//!   `SIGTERM`, so a member's release (`kill -9 -1`) leaves no zombies.
//! - `shell` confines itself ([`policy`]) and runs one `bash -c` script in
//!   its own process group, killing the group when the script ends or its
//!   timeout passes. It never inspects the script.
//! - `op` serves [`proto::Op`] read, write, glob and grep requests with real
//!   path confinement (symlinks resolved, escapes refused) under the same
//!   confinement.
//! - `reset` kills every process of the container but PID 1 and empties the
//!   member's directories, for the next member.
//!
//! Confinement is Landlock (no privileges needed): `no_new_privs`, the whole
//! filesystem read-only, read-write only beneath the member's work volume,
//! its temporary directories, the shared caches and `/dev`, and (ABI 6 and
//! later) no connecting to abstract UNIX sockets made outside the domain,
//! since every container of a pod shares one network namespace. Signals
//! need no scoping: each container has its own PID namespace. A kernel
//! without Landlock is refused, never silently unconfined.
#![warn(missing_docs)]

pub mod marker;
pub mod proto;

#[cfg(target_os = "linux")]
pub mod linux;

#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(target_os = "linux")]
pub mod hashes;

#[cfg(target_os = "linux")]
pub mod target;

#[cfg(target_os = "linux")]
pub mod jobs;

/// Exit code of `shell` when its script ran past `--timeout-ms` and was
/// killed; stderr ends with [`TIMEOUT_MARKER`].
pub const EXIT_TIMED_OUT: i32 = 197;
/// Exit code of `shell` when its script was killed by a signal; stderr ends
/// with [`SIGNAL_MARKER`].
pub const EXIT_SIGNALED: i32 = 198;
/// Exit code of every mode when it could not start at all (bad arguments, a
/// confinement failure, a working directory outside the work root).
pub const EXIT_SETUP: i32 = 199;
/// The line `shell` writes to stderr before [`EXIT_TIMED_OUT`].
pub const TIMEOUT_MARKER: &str = "daimyo-exec: timed out";
/// The line prefix `shell` writes to stderr before [`EXIT_SIGNALED`].
pub const SIGNAL_MARKER: &str = "daimyo-exec: killed by signal";

/// The work root of a member container: the member's tree.
pub const WORK_DIR: &str = "/workspace/work";
/// `HOME` of every member command.
pub const HOME_DIR: &str = "/workspace/home";
/// Supervised remote job state (logs + status), deliberately outside Landlock's
/// read-write paths so confined scripts cannot tamper with their own records.
pub const JOBS_DIR: &str = "/workspace/jobs";
/// The member's whole volume.
pub const VOLUME_DIR: &str = "/workspace";
/// Default git HTTP low-speed limit (bytes/sec) applied when unset so stalled
/// clones and fetches fail cleanly instead of hanging until command timeout.
pub const DEFAULT_GIT_HTTP_LOW_SPEED_LIMIT: &str = "1024";
/// Default duration (seconds) below [`DEFAULT_GIT_HTTP_LOW_SPEED_LIMIT`] before
/// git aborts a stalled HTTP transfer.
pub const DEFAULT_GIT_HTTP_LOW_SPEED_TIME: &str = "120";

/// Returns default `GIT_HTTP_LOW_SPEED_*` variables missing from both the
/// inherited environment and caller-provided `overrides`, preserving explicit
/// caller values (including `"0"`).
pub fn missing_default_git_env(
    inherited_has: impl Fn(&str) -> bool,
    overrides: &[(String, String)],
) -> Vec<(&'static str, &'static str)> {
    [
        ("GIT_HTTP_LOW_SPEED_LIMIT", DEFAULT_GIT_HTTP_LOW_SPEED_LIMIT),
        ("GIT_HTTP_LOW_SPEED_TIME", DEFAULT_GIT_HTTP_LOW_SPEED_TIME),
    ]
    .into_iter()
    .filter(|(key, _)| !inherited_has(key) && !overrides.iter().any(|(k, _)| k == key))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_git_env_sets_missing_keys_and_preserves_overrides() {
        assert_eq!(
            missing_default_git_env(|_| false, &[]),
            vec![
                ("GIT_HTTP_LOW_SPEED_LIMIT", "1024"),
                ("GIT_HTTP_LOW_SPEED_TIME", "120"),
            ]
        );
        assert_eq!(
            missing_default_git_env(
                |k| k == "GIT_HTTP_LOW_SPEED_LIMIT",
                &[("GIT_HTTP_LOW_SPEED_TIME".to_owned(), "0".to_owned())],
            ),
            vec![]
        );
        assert_eq!(
            missing_default_git_env(|k| k == "GIT_HTTP_LOW_SPEED_LIMIT", &[]),
            vec![("GIT_HTTP_LOW_SPEED_TIME", "120")]
        );
        assert_eq!(
            missing_default_git_env(
                |_| false,
                &[("GIT_HTTP_LOW_SPEED_LIMIT".to_owned(), "4096".to_owned())],
            ),
            vec![("GIT_HTTP_LOW_SPEED_TIME", "120")]
        );
    }
}
