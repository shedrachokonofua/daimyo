//! `daimyo-sidecar read-grants` and `install-grants`: delivers a renewed
//! grants file (X5).
//!
//! The engine cannot count on the kubelet to refresh the grants Secret mount
//! of a running Kata pod, so it execs these commands into the sidecar:
//!
//! 1. `read-grants` prints the exact bytes the proxy is enforcing (the live
//!    copy when it exists, else the Secret mount) on stdout.
//! 2. `install-grants --expected-sha256 <hex>` reads the new file from
//!    **stdin** and installs it only if the bytes the proxy is enforcing
//!    still hash to `<hex>` (a compare-and-swap on the exact effective
//!    bytes). The hash is not a secret and travels in argv; credentials never
//!    do: an exec argv is part of the apiserver request URI and lands in audit
//!    logs.
//!
//! The compare, the write and the rename happen under an exclusive advisory
//! lock on `<live dir>/install.lock`, a persistent file that is never
//! removed or replaced (a lock on a replaced inode would exclude nobody), so
//! an install delayed in the exec transport cannot overwrite a newer file
//! another install already put in place: its expected hash is stale by then
//! and it is refused before anything is written.
//!
//! The file is written atomically to `<live dir>/grants.json`
//! ([`crate::grants::live_dir`]), an in-memory emptyDir only the sidecar
//! mounts. [`crate::grants::GrantsWatch`] prefers that file over the Secret
//! mount, and so does a restarted sidecar container.

use std::io::{BufRead, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use daimyo_types::grants::GrantsFile;
use sha2::{Digest, Sha256};

use crate::error::Error;
use crate::grants::{GRANTS_FILE_NAME, live_dir, live_file, read_current};

/// Largest grants file accepted on stdin. A Secret holds at most 1 MiB, and
/// the engine writes the same bytes there, so anything larger is not a grants
/// file.
const MAX_GRANTS_BYTES: u64 = 1024 * 1024;

/// File name of the install lock inside the live directory.
pub const LOCK_FILE_NAME: &str = "install.lock";

/// The expected-hash flag `install-grants` requires.
const EXPECTED_FLAG: &str = "--expected-sha256";
/// Optional flag telling `install-grants` to wait for the live sidecar proxy
/// to observe the installed grants and drain in-flight Git writes.
const WAIT_DRAIN_FLAG: &str = "--wait-drain";

/// Lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Runs `read-grants`: prints the exact bytes the proxy is enforcing on
/// stdout, with no framing and no logging of them.
///
/// The live copy wins when it exists, else the Secret mount
/// ([`read_current`]); a live copy that cannot be read is an error rather
/// than a fall back to an older Secret. Takes no arguments.
pub async fn read_grants_command(args: &[String]) -> Result<(), Error> {
    if let Some(arg) = args.first() {
        return Err(Error::InstallGrants(format!(
            "read-grants takes no arguments, got {arg}"
        )));
    }
    let bytes = effective_bytes(&crate::config::grants_path(None), &live_file())?;
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(&bytes)
        .and_then(|()| stdout.flush())
        .map_err(|source| Error::Io {
            context: "writing the grants file to stdout".to_owned(),
            source,
        })
}

/// The exact bytes the proxy enforces: `live` when it exists, else `mounted`.
fn effective_bytes(mounted: &Path, live: &Path) -> Result<Vec<u8>, Error> {
    let (source, read) = read_current(mounted, Some(live));
    read.map_err(|source_error| Error::ReadGrants {
        path: match source {
            crate::grants::Source::Live => live.to_path_buf(),
            crate::grants::Source::Mounted => mounted.to_path_buf(),
        },
        source: source_error,
    })
}

/// Runs `install-grants --expected-sha256 <hex>`: reads the grants file from
/// stdin and installs it if the current effective bytes still hash to `<hex>`.
///
/// The file is one line of compact JSON (the engine's serialization never
/// holds a raw newline), so the command stops at the first `\n` or at EOF,
/// whichever comes first. It never depends on the exec transport signalling
/// stdin close, which `v4.channel.k8s.io` cannot do.
///
/// Exits non-zero (by returning an error) when the flag is missing or
/// malformed, stdin is not a valid grants file, names another workload than
/// the mounted Secret file, the current bytes no longer match the expected
/// hash, or the file cannot be written. Nothing is written on refusal.
pub async fn install_grants_command(args: &[String]) -> Result<(), Error> {
    let (expected, wait_drain) = parse_args(args)?;
    let mut bytes = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_GRANTS_BYTES + 1)
        .read_until(b'\n', &mut bytes)
        .map_err(|source| Error::Io {
            context: "reading the grants file from stdin".to_owned(),
            source,
        })?;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    let mounted = crate::config::grants_path(None);
    install(&bytes, &expected, &mounted, &live_dir())?;
    if wait_drain {
        let installed_sha = sha256_hex(&bytes);
        wait_for_drain(&installed_sha).await?;
    }
    tracing::info!(live = %live_dir().display(), wait_drain, "installed renewed grants");
    Ok(())
}

/// Polls the local sidecar's `/drain-status` endpoint until it reports the
/// newly installed grants SHA-256 and zero in-flight Git writes.
async fn wait_for_drain(installed_sha: &str) -> Result<(), Error> {
    let url = format!(
        "http://127.0.0.1:{}/drain-status",
        daimyo_types::contract::ports::READINESS
    );
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .map_err(|e| Error::InstallGrants(format!("building drain-status client: {e}")))?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Ok(resp) = client.get(&url).send().await
            && resp.status().is_success()
            && let Ok(body) = resp.json::<serde_json::Value>().await
        {
            let sha_ok = body.get("grantsSha256").and_then(|v| v.as_str()) == Some(installed_sha);
            let drained = body
                .get("inFlightGitWrites")
                .and_then(|v| v.as_u64())
                .is_some_and(|n| n == 0);
            if sha_ok && drained {
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::InstallGrants(
                "sidecar did not confirm grant drain before timeout".to_owned(),
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// The expected hash from `--expected-sha256 <hex>` (lowercased) and optional `--wait-drain`.
fn parse_args(args: &[String]) -> Result<(String, bool), Error> {
    let (flag, value, wait_drain) = match args {
        [flag, value] => (flag, value, false),
        [flag, value, third] if third == WAIT_DRAIN_FLAG => (flag, value, true),
        [first, flag, value] if first == WAIT_DRAIN_FLAG => (flag, value, true),
        _ => {
            return Err(Error::InstallGrants(format!(
                "usage: install-grants {EXPECTED_FLAG} <sha256 hex> [{WAIT_DRAIN_FLAG}]; the grants file is read from stdin"
            )));
        }
    };
    if flag != EXPECTED_FLAG {
        return Err(Error::InstallGrants(format!("unexpected argument {flag}")));
    }
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(Error::InstallGrants(format!(
            "{EXPECTED_FLAG} takes 64 hex digits"
        )));
    }
    Ok((value.to_ascii_lowercase(), wait_drain))
}

/// Validates `bytes` as a grants file and installs it as
/// `<live_dir>/grants.json`, provided the bytes currently in force still
/// hash to `expected_sha256` (lowercase hex).
///
/// Refuses invalid JSON, a file for another workload than the `mounted`
/// Secret file's (a renewal never changes it), and a stale `expected_sha256`.
/// Nothing is written on refusal. The compare, the write and the rename all
/// happen under an exclusive lock on `<live_dir>/install.lock`, so two
/// installs never interleave. The write is atomic: a temp file in `live_dir`,
/// flushed to storage, then renamed over the target, so a reader sees the old
/// file or the new one, never a partial one.
pub fn install(
    bytes: &[u8],
    expected_sha256: &str,
    mounted: &Path,
    live_dir: &Path,
) -> Result<(), Error> {
    if bytes.len() as u64 > MAX_GRANTS_BYTES {
        return Err(Error::InstallGrants(format!(
            "the grants file exceeds {MAX_GRANTS_BYTES} bytes"
        )));
    }
    let grants = parse(bytes, "stdin")?;
    check_workload(&grants, mounted)?;

    std::fs::create_dir_all(live_dir).map_err(|source| Error::Io {
        context: format!("creating {}", live_dir.display()),
        source,
    })?;
    // The lock file is persistent and never removed, replaced or renamed: the
    // lock belongs to its inode. It is not the rename target either. It is
    // released when `lock` drops at the end of this function, after the rename.
    let lock_path = live_dir.join(LOCK_FILE_NAME);
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(|source| Error::Io {
            context: format!("opening {}", lock_path.display()),
            source,
        })?;
    lock.lock().map_err(|source| Error::Io {
        context: format!("locking {}", lock_path.display()),
        source,
    })?;

    let target = live_dir.join(GRANTS_FILE_NAME);
    let current = effective_bytes(mounted, &target)?;
    if sha256_hex(&current) != expected_sha256 {
        return Err(Error::InstallGrants(
            "the pod's grants changed since they were read; nothing was installed".to_owned(),
        ));
    }
    if let Ok(current_grants) = parse(&current, "the current grants file")
        && current_grants.revoked
        && !grants.revoked
    {
        return Err(Error::InstallGrants(
            "refusing to overwrite revoked grants with non-revoked grants".to_owned(),
        ));
    }
    let temp = live_dir.join(format!(".{GRANTS_FILE_NAME}.{}.tmp", std::process::id()));
    let written = write_synced(&temp, bytes).and_then(|()| std::fs::rename(&temp, &target));
    if let Err(source) = written {
        let _ = std::fs::remove_file(&temp);
        return Err(Error::Io {
            context: format!("writing {}", target.display()),
            source,
        });
    }
    Ok(())
}

/// Refuses `grants` for another workload than the one in the `mounted` Secret
/// file. An absent mounted file proves nothing and is accepted; one that exists
/// but cannot be read or parsed cannot be compared and is refused.
fn check_workload(grants: &GrantsFile, mounted: &Path) -> Result<(), Error> {
    let current = match std::fs::read(mounted) {
        Ok(current) => current,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(Error::ReadGrants {
                path: mounted.to_path_buf(),
                source,
            });
        }
    };
    let current = parse(&current, "the mounted grants file")?;
    if current.workload != grants.workload {
        return Err(Error::InstallGrants(format!(
            "the grants name workload {}, but this pod runs {}",
            grants.workload, current.workload
        )));
    }
    Ok(())
}

/// Parses `bytes` as a grants file. The error names only where parsing
/// stopped: serde's message can quote the offending value, which here is a
/// credential, and the exec's stderr reaches the engine's logs.
fn parse(bytes: &[u8], what: &str) -> Result<GrantsFile, Error> {
    serde_json::from_slice(bytes).map_err(|error| {
        Error::InstallGrants(format!(
            "{what} is not a grants file (line {}, column {})",
            error.line(),
            error.column()
        ))
    })
}

/// Creates `path` (mode 0600, never overwriting), writes `bytes` and flushes
/// them to storage.
fn write_synced(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    // A leftover from a killed run of the same pid number must not block this.
    let _ = std::fs::remove_file(path);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use super::*;
    use crate::config::SidecarConfig;
    use crate::grants::GrantsWatch;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "daimyo-install-grants-{label}-{}-{}",
                std::process::id(),
                ulid::Ulid::generate()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    const TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const OTHER_TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    fn file(task: &str, token: &str) -> String {
        format!(
            r#"{{"workload":{{"kind":"task","id":"{task}"}},"grants":[{{"kind":"model","name":"primary","upstream":"http://127.0.0.1:9","token":"{token}"}}]}}"#
        )
    }

    fn token_of(grants: &GrantsFile) -> String {
        match &grants.grants[0] {
            daimyo_types::grants::IssuedGrant::Model { token, .. } => token.expose().to_owned(),
            _ => panic!("expected a model grant"),
        }
    }

    /// A pod's two grants locations: the read-only Secret mount and the live dir.
    struct Pod {
        _root: TempDir,
        mounted: PathBuf,
        live_dir: PathBuf,
    }

    impl Pod {
        fn new(token: &str) -> Self {
            let root = TempDir::new("pod");
            let mounted = root.path().join("grants").join("grants.json");
            std::fs::create_dir_all(mounted.parent().unwrap()).unwrap();
            std::fs::write(&mounted, file(TASK, token)).unwrap();
            let live_dir = root.path().join("grants-live");
            std::fs::create_dir_all(&live_dir).unwrap();
            Self {
                _root: root,
                mounted,
                live_dir,
            }
        }

        fn live_file(&self) -> PathBuf {
            self.live_dir.join("grants.json")
        }

        fn lock_file(&self) -> PathBuf {
            self.live_dir.join(LOCK_FILE_NAME)
        }

        /// The exact bytes the proxy enforces, as `read-grants` prints them.
        fn effective(&self) -> Vec<u8> {
            read_current(&self.mounted, Some(&self.live_file()))
                .1
                .unwrap()
        }

        fn expected(&self) -> String {
            sha256_hex(&self.effective())
        }

        /// What the engine does: hash the bytes it just read, then install
        /// the candidate against them.
        fn install(&self, bytes: &str) -> Result<(), Error> {
            install(
                bytes.as_bytes(),
                &self.expected(),
                &self.mounted,
                &self.live_dir,
            )
        }

        /// A watch built the way startup builds it: from the preferred copy.
        fn watch(&self) -> GrantsWatch {
            let config =
                SidecarConfig::load_with_live(Some(&self.mounted), Some(&self.live_file()))
                    .unwrap();
            GrantsWatch::with_live(
                config.grants_path.clone(),
                config.live_path.clone(),
                config.grants.clone(),
            )
        }
    }

    #[test]
    fn an_installed_file_reaches_the_watch_without_touching_the_mounted_one() {
        let pod = Pod::new("secret-token");
        let watch = pod.watch();
        assert_eq!(token_of(&watch.current()), "secret-token");
        let generation = watch.generation();

        pod.install(&file(TASK, "renewed-token")).unwrap();

        assert_eq!(token_of(&watch.current()), "renewed-token");
        assert_eq!(watch.generation(), generation + 1);
        assert_eq!(
            std::fs::read_to_string(&pod.mounted).unwrap(),
            file(TASK, "secret-token"),
            "the Secret mount is read-only to the sidecar and stays as it was"
        );
        let live = std::fs::metadata(pod.live_file()).unwrap();
        assert_eq!(live.permissions().mode() & 0o777, 0o600);
        let mut leftovers: Vec<_> = std::fs::read_dir(&pod.live_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        leftovers.sort();
        assert_eq!(leftovers, ["grants.json", "install.lock"]);
        let lock = std::fs::metadata(pod.lock_file()).unwrap();
        assert_eq!(lock.permissions().mode() & 0o777, 0o600);

        pod.install(&file(TASK, "again-token")).unwrap();
        assert_eq!(token_of(&watch.current()), "again-token");
    }

    #[test]
    fn invalid_json_is_refused_and_leaves_the_live_file_alone() {
        let pod = Pod::new("secret-token");
        pod.install(&file(TASK, "good-token")).unwrap();
        let before = std::fs::read(pod.live_file()).unwrap();

        let error = pod.install("{not json").unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        let error = pod.install("").unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        // A credential of the wrong type must not be quoted back: the exec's
        // stderr reaches the engine's logs.
        let mistyped = r#"{"workload":"sk-leak-me","grants":[]}"#;
        let error = pod.install(mistyped).unwrap_err();
        assert!(!error.to_string().contains("sk-leak-me"), "{error}");

        assert_eq!(std::fs::read(pod.live_file()).unwrap(), before);
        assert_eq!(token_of(&pod.watch().current()), "good-token");
    }

    #[test]
    fn invalid_json_with_no_live_file_writes_nothing() {
        let pod = Pod::new("secret-token");
        pod.install("nope").unwrap_err();
        assert!(!pod.live_file().exists());
        assert_eq!(std::fs::read_dir(&pod.live_dir).unwrap().count(), 0);
    }

    #[test]
    fn a_file_for_another_workload_is_refused() {
        let pod = Pod::new("secret-token");
        let error = pod.install(&file(OTHER_TASK, "stolen-token")).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert!(
            !error.to_string().contains("stolen-token"),
            "the refusal never echoes a credential"
        );
        assert!(!pod.live_file().exists());
    }

    #[test]
    fn an_unreadable_mounted_file_cannot_vouch_for_the_workload() {
        let pod = Pod::new("secret-token");
        std::fs::write(&pod.mounted, "garbage").unwrap();
        let error = pod.install(&file(TASK, "t")).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert!(!pod.live_file().exists());
    }

    #[test]
    fn a_missing_mounted_file_does_not_block_a_later_install() {
        let pod = Pod::new("secret-token");
        pod.install(&file(TASK, "first")).unwrap();
        std::fs::remove_file(&pod.mounted).unwrap();
        pod.install(&file(TASK, "second")).unwrap();
        assert_eq!(token_of(&pod.watch().current()), "second");
    }

    #[test]
    fn the_correct_expected_hash_installs_and_a_stale_one_is_refused_before_writing() {
        let pod = Pod::new("secret-token");
        let stale = pod.expected();
        assert_eq!(stale, sha256_hex(file(TASK, "secret-token").as_bytes()));

        // The first delivery is accepted: the pod now enforces `accepted`.
        let accepted = file(TASK, "accepted-token");
        install(accepted.as_bytes(), &stale, &pod.mounted, &pod.live_dir).unwrap();
        assert_eq!(pod.effective(), accepted.as_bytes());

        // A delivery that was read against the old file and arrives late
        // finds a different file in force and must not overwrite it.
        let delayed = file(TASK, "delayed-token");
        let error = install(delayed.as_bytes(), &stale, &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert!(!error.to_string().contains("delayed-token"), "{error}");
        assert_eq!(pod.effective(), accepted.as_bytes());
        assert_eq!(std::fs::read(pod.live_file()).unwrap(), accepted.as_bytes());
        let leftovers = std::fs::read_dir(&pod.live_dir).unwrap().count();
        assert_eq!(leftovers, 2, "only grants.json and install.lock");

        // A delivery read against the file now in force is accepted.
        pod.install(&file(TASK, "next-token")).unwrap();
        assert_eq!(token_of(&pod.watch().current()), "next-token");
    }

    #[test]
    fn a_wrong_expected_hash_with_no_live_file_writes_no_grants() {
        let pod = Pod::new("secret-token");
        let wrong = sha256_hex(b"something else");
        let error = install(
            file(TASK, "t").as_bytes(),
            &wrong,
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert!(!pod.live_file().exists());
        assert_eq!(token_of(&pod.watch().current()), "secret-token");
    }

    #[test]
    fn the_lock_file_keeps_its_inode_across_installs() {
        use std::os::unix::fs::MetadataExt;
        let pod = Pod::new("secret-token");
        pod.install(&file(TASK, "one")).unwrap();
        let inode = std::fs::metadata(pod.lock_file()).unwrap().ino();
        pod.install(&file(TASK, "two")).unwrap();
        pod.install(&file(TASK, "three")).unwrap();
        assert_eq!(std::fs::metadata(pod.lock_file()).unwrap().ino(), inode);
    }

    #[test]
    fn an_install_waits_for_the_lock_and_then_compares_against_the_winner() {
        let pod = Pod::new("secret-token");
        let stale = pod.expected();
        std::fs::create_dir_all(&pod.live_dir).unwrap();
        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(pod.lock_file())
            .unwrap();
        held.lock().unwrap();

        let (mounted, live_dir) = (pod.mounted.clone(), pod.live_dir.clone());
        let waiter = std::thread::spawn(move || {
            install(
                file(TASK, "late-token").as_bytes(),
                &stale,
                &mounted,
                &live_dir,
            )
        });
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(!waiter.is_finished(), "the install must wait for the lock");
        assert!(!pod.live_file().exists());

        // The lock holder (another install) finishes first by writing the
        // winner's file directly, then releases.
        std::fs::write(pod.live_file(), file(TASK, "winner-token")).unwrap();
        held.unlock().unwrap();

        let error = waiter.join().unwrap().unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert_eq!(token_of(&pod.watch().current()), "winner-token");
    }

    #[test]
    fn a_lock_that_cannot_be_taken_is_an_error_and_writes_nothing() {
        let pod = Pod::new("secret-token");
        std::fs::create_dir(pod.lock_file()).unwrap();
        let error = pod.install(&file(TASK, "t")).unwrap_err();
        assert!(matches!(error, Error::Io { .. }), "{error}");
        assert!(!pod.live_file().exists());
    }

    #[test]
    fn read_grants_returns_the_exact_effective_bytes() {
        let pod = Pod::new("secret-token");
        let mounted_bytes = std::fs::read(&pod.mounted).unwrap();
        assert_eq!(
            effective_bytes(&pod.mounted, &pod.live_file()).unwrap(),
            mounted_bytes,
            "no live copy yet: the mounted file is the effective one"
        );

        // Bytes no serializer would produce survive untouched.
        let live = format!("{} ", file(TASK, "live-token"));
        std::fs::write(pod.live_file(), &live).unwrap();
        assert_eq!(
            effective_bytes(&pod.mounted, &pod.live_file()).unwrap(),
            live.as_bytes(),
            "the live copy wins"
        );
    }

    #[test]
    fn an_unreadable_live_copy_is_not_replaced_by_the_older_mounted_one() {
        let pod = Pod::new("secret-token");
        std::fs::create_dir(pod.live_file()).unwrap();
        let error = effective_bytes(&pod.mounted, &pod.live_file()).unwrap_err();
        assert!(matches!(error, Error::ReadGrants { .. }), "{error}");
    }

    #[test]
    fn without_a_live_file_the_mounted_one_is_used() {
        let pod = Pod::new("secret-token");
        let watch = pod.watch();
        assert!(!pod.live_file().exists());
        assert_eq!(token_of(&watch.current()), "secret-token");
        assert_eq!(watch.generation(), 0, "a missing live file is not a change");
        std::fs::write(&pod.mounted, file(TASK, "secret-v2")).unwrap();
        assert_eq!(token_of(&watch.current()), "secret-v2");
    }

    #[test]
    fn startup_prefers_the_live_file() {
        let pod = Pod::new("stale-secret");
        let from_secret =
            SidecarConfig::load_with_live(Some(&pod.mounted), Some(&pod.live_file())).unwrap();
        assert_eq!(token_of(&from_secret.grants), "stale-secret");

        pod.install(&file(TASK, "live-token")).unwrap();
        let restarted =
            SidecarConfig::load_with_live(Some(&pod.mounted), Some(&pod.live_file())).unwrap();
        assert_eq!(token_of(&restarted.grants), "live-token");
        assert_eq!(
            restarted.grants_path.as_deref(),
            Some(pod.mounted.as_path())
        );
        assert_eq!(
            restarted.live_path.as_deref(),
            Some(pod.live_file().as_path())
        );

        // A watch built from that config sees no change until the next install.
        let watch = GrantsWatch::with_live(
            restarted.grants_path.clone(),
            restarted.live_path.clone(),
            restarted.grants.clone(),
        );
        assert_eq!(token_of(&watch.current()), "live-token");
        assert_eq!(watch.generation(), 0);
    }

    #[test]
    fn startup_without_a_live_file_loads_the_mounted_one() {
        let pod = Pod::new("secret-token");
        let config =
            SidecarConfig::load_with_live(Some(&pod.mounted), Some(&pod.live_file())).unwrap();
        assert_eq!(token_of(&config.grants), "secret-token");
    }

    #[test]
    fn only_the_expected_sha256_flag_is_accepted() {
        let hash = sha256_hex(b"x");
        let args = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            parse_args(&args(&["--expected-sha256", &hash])).unwrap(),
            (hash.clone(), false)
        );
        assert_eq!(
            parse_args(&args(&["--expected-sha256", &hash.to_uppercase()])).unwrap(),
            (hash.clone(), false)
        );
        assert_eq!(
            parse_args(&args(&["--expected-sha256", &hash, "--wait-drain"])).unwrap(),
            (hash.clone(), true)
        );
        for bad in [
            args(&[]),
            args(&["--expected-sha256"]),
            args(&["--grants", &hash]),
            args(&["--expected-sha256", "abc"]),
            args(&["--expected-sha256", &"z".repeat(64)]),
            args(&["--expected-sha256", &hash, "extra"]),
        ] {
            let error = parse_args(&bad).unwrap_err();
            assert!(matches!(error, Error::InstallGrants(_)), "{bad:?}: {error}");
        }
    }
}
