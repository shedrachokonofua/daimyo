//! `daimyo-sidecar install-grants`: delivers a renewed grants file (X5).
//!
//! The engine cannot count on the kubelet to refresh the grants Secret mount
//! of a running Kata pod, so it execs this command into the sidecar and sends
//! the new file on **stdin**. Credentials never travel in argv or env: an exec
//! argv is part of the apiserver request URI and lands in audit logs.
//!
//! The command validates the file and writes it atomically to
//! `<live dir>/grants.json` ([`crate::grants::live_dir`]), an in-memory
//! emptyDir only the sidecar mounts. [`crate::grants::GrantsWatch`] prefers
//! that file over the Secret mount, and so does a restarted sidecar container.

use std::io::{BufRead, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use daimyo_types::grants::GrantsFile;

use crate::error::Error;
use crate::grants::{GRANTS_FILE_NAME, live_dir};

/// Largest grants file accepted on stdin. A Secret holds at most 1 MiB, and
/// the engine writes the same bytes there, so anything larger is not a grants
/// file.
const MAX_GRANTS_BYTES: u64 = 1024 * 1024;

/// Runs `install-grants`: reads the grants file from stdin and installs it.
///
/// The file is one line of compact JSON (the engine's serialization never
/// holds a raw newline), so the command stops at the first `\n` or at EOF,
/// whichever comes first. It never depends on the exec transport signalling
/// stdin close, which `v4.channel.k8s.io` cannot do.
///
/// Takes no arguments. Exits non-zero (by returning an error) when stdin is
/// not a valid grants file, names another workload than the mounted Secret
/// file, or cannot be written.
pub async fn install_grants_command(args: &[String]) -> Result<(), Error> {
    if let Some(arg) = args.first() {
        return Err(Error::InstallGrants(format!(
            "unexpected argument {arg}; the grants file is read from stdin"
        )));
    }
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
    install(&bytes, &mounted, &live_dir())?;
    tracing::info!(live = %live_dir().display(), "installed renewed grants");
    Ok(())
}

/// Validates `bytes` as a grants file and installs it as
/// `<live_dir>/grants.json`.
///
/// Refuses invalid JSON and, when the `mounted` Secret file is readable, a
/// file for another workload (a renewal never changes it). Nothing is written
/// on refusal. The write is atomic: a temp file in `live_dir`, flushed to
/// storage, then renamed over the target, so a reader sees the old file or
/// the new one, never a partial one.
pub fn install(bytes: &[u8], mounted: &Path, live_dir: &Path) -> Result<(), Error> {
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
    let target = live_dir.join(GRANTS_FILE_NAME);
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

        install(
            file(TASK, "renewed-token").as_bytes(),
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap();

        assert_eq!(token_of(&watch.current()), "renewed-token");
        assert_eq!(watch.generation(), generation + 1);
        assert_eq!(
            std::fs::read_to_string(&pod.mounted).unwrap(),
            file(TASK, "secret-token"),
            "the Secret mount is read-only to the sidecar and stays as it was"
        );
        let live = std::fs::metadata(pod.live_file()).unwrap();
        assert_eq!(live.permissions().mode() & 0o777, 0o600);
        let leftovers: Vec<_> = std::fs::read_dir(&pod.live_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, vec![std::ffi::OsString::from("grants.json")]);

        install(
            file(TASK, "again-token").as_bytes(),
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap();
        assert_eq!(token_of(&watch.current()), "again-token");
    }

    #[test]
    fn invalid_json_is_refused_and_leaves_the_live_file_alone() {
        let pod = Pod::new("secret-token");
        install(
            file(TASK, "good-token").as_bytes(),
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap();
        let before = std::fs::read(pod.live_file()).unwrap();

        let error = install(b"{not json", &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        let error = install(b"", &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        // A credential of the wrong type must not be quoted back: the exec's
        // stderr reaches the engine's logs.
        let mistyped = r#"{"workload":"sk-leak-me","grants":[]}"#;
        let error = install(mistyped.as_bytes(), &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(!error.to_string().contains("sk-leak-me"), "{error}");

        assert_eq!(std::fs::read(pod.live_file()).unwrap(), before);
        assert_eq!(token_of(&pod.watch().current()), "good-token");
    }

    #[test]
    fn invalid_json_with_no_live_file_writes_nothing() {
        let pod = Pod::new("secret-token");
        install(b"nope", &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(!pod.live_file().exists());
        assert_eq!(std::fs::read_dir(&pod.live_dir).unwrap().count(), 0);
    }

    #[test]
    fn a_file_for_another_workload_is_refused() {
        let pod = Pod::new("secret-token");
        let error = install(
            file(OTHER_TASK, "stolen-token").as_bytes(),
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap_err();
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
        let error = install(file(TASK, "t").as_bytes(), &pod.mounted, &pod.live_dir).unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
        assert!(!pod.live_file().exists());
    }

    #[test]
    fn a_missing_mounted_file_does_not_block_the_install() {
        let pod = Pod::new("secret-token");
        std::fs::remove_file(&pod.mounted).unwrap();
        install(file(TASK, "t").as_bytes(), &pod.mounted, &pod.live_dir).unwrap();
        assert!(pod.live_file().exists());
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

        install(
            file(TASK, "live-token").as_bytes(),
            &pod.mounted,
            &pod.live_dir,
        )
        .unwrap();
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

    #[tokio::test]
    async fn the_command_takes_no_arguments() {
        let error = install_grants_command(&["--grants".to_owned()])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InstallGrants(_)), "{error}");
    }
}
