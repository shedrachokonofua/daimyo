//! `daimyo-exec` on a real Linux kernel: path confinement, the file
//! primitives, the script runner and Landlock. Tests needing Landlock skip
//! (and say so) on a kernel without it.
#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::{Command, Stdio};

use daimyo_exec::proto::{GrepMatch, Reply, Request};
use daimyo_exec::{EXIT_SETUP, EXIT_TIMED_OUT, TIMEOUT_MARKER, confine, serve};

const BIN: &str = env!("CARGO_BIN_EXE_daimyo-exec");

fn tree() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir_all(work.join("src/nested")).unwrap();
    fs::write(work.join("src/lib.rs"), "fn alpha() {}\nfn beta() {}\n").unwrap();
    fs::write(work.join("src/nested/mod.rs"), "// alpha again\n").unwrap();
    fs::write(work.join("README"), "alpha\n").unwrap();
    fs::write(work.join("blob.bin"), b"alpha\0binary").unwrap();
    fs::create_dir_all(dir.path().join("outside")).unwrap();
    fs::write(dir.path().join("outside/secret"), "secret alpha\n").unwrap();
    (dir, work)
}

#[test]
fn confine_refuses_dot_dot_absolute_and_symlink_escapes() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    symlink(work.join("src"), work.join("inner")).unwrap();
    assert!(confine(&work, "../outside/secret").is_err());
    assert!(confine(&work, "/etc/passwd").is_err());
    assert!(confine(&work, "a//b").is_err());
    assert!(confine(&work, "escape/secret").is_err());
    assert!(confine(&work, "escape/new/file").is_err());
    let inner = confine(&work, "inner/lib.rs").unwrap();
    assert!(inner.ends_with("work/src/lib.rs"), "{}", inner.display());
    let fresh = confine(&work, "new/dir/file.txt").unwrap();
    assert!(fresh.ends_with("work/new/dir/file.txt"));
    assert!(confine(&work, "").unwrap().ends_with("work"));
}

#[test]
fn read_reports_missing_too_large_and_escapes() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside/secret"), work.join("leak")).unwrap();
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "README".into(),
                max_bytes: 100
            }
        ),
        Reply::Content {
            content: b"alpha\n".to_vec()
        }
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "README".into(),
                max_bytes: 2
            }
        ),
        Reply::TooLarge { size: 6 }
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "nope".into(),
                max_bytes: 2
            }
        ),
        Reply::NotFound
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "src".into(),
                max_bytes: 2
            }
        ),
        Reply::NotFound
    );
    assert!(matches!(
        serve(&work, Request::Read { path: "leak".into(), max_bytes: 100 }),
        Reply::Failed { message } if message.contains("outside the work root")
    ));
}

#[test]
fn write_creates_parents_and_compares_before_writing() {
    let (dir, work) = tree();
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"one".to_vec(),
                expect: None
            }
        ),
        Reply::Written
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"one");
    // A stale expectation changes nothing.
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"two".to_vec(),
                expect: Some(b"zero".to_vec()),
            }
        ),
        Reply::Conflict
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"one");
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"two!".to_vec(),
                expect: Some(b"one".to_vec()),
            }
        ),
        Reply::Written
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"two!");
    // Expecting content of a missing file is a conflict, not a create.
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "missing".into(),
                content: b"x".to_vec(),
                expect: Some(Vec::new()),
            }
        ),
        Reply::Conflict
    );
    assert!(!work.join("missing").exists());
    // No write through a link out of the root.
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    assert!(matches!(
        serve(
            &work,
            Request::Write {
                path: "escape/x".into(),
                content: b"x".to_vec(),
                expect: None
            }
        ),
        Reply::Failed { .. }
    ));
    assert!(!dir.path().join("outside/x").exists());
}

#[test]
fn glob_lists_matching_regular_files_without_following_links() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let Reply::Paths { paths, truncated } = serve(
        &work,
        Request::Glob {
            pattern: "**/*.rs".into(),
        },
    ) else {
        panic!("not paths");
    };
    assert!(!truncated);
    assert_eq!(paths, vec!["src/lib.rs", "src/nested/mod.rs"]);
    let Reply::Paths { paths, .. } = serve(
        &work,
        Request::Glob {
            pattern: "src/nested/*".into(),
        },
    ) else {
        panic!("not paths");
    };
    assert_eq!(paths, vec!["src/nested/mod.rs"]);
}

#[test]
fn grep_matches_text_files_in_path_order_and_caps() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let Reply::Matches { matches } = serve(
        &work,
        Request::Grep {
            pattern: "alpha".into(),
            path: String::new(),
            max_matches: 10,
        },
    ) else {
        panic!("not matches");
    };
    let found: Vec<(&str, u64)> = matches.iter().map(|m| (m.path.as_str(), m.line)).collect();
    assert_eq!(
        found,
        vec![("README", 1), ("src/lib.rs", 1), ("src/nested/mod.rs", 1)]
    );
    let Reply::Matches { matches } = serve(
        &work,
        Request::Grep {
            pattern: "^fn".into(),
            path: "src/lib.rs".into(),
            max_matches: 1,
        },
    ) else {
        panic!("not matches");
    };
    assert_eq!(
        matches,
        vec![GrepMatch {
            path: "src/lib.rs".into(),
            line: 1,
            text: "fn alpha() {}".into()
        }]
    );
    assert!(matches!(
        serve(
            &work,
            Request::Grep {
                pattern: "(".into(),
                path: String::new(),
                max_matches: 1
            }
        ),
        Reply::Failed { .. }
    ));
    assert!(matches!(
        serve(
            &work,
            Request::Grep {
                pattern: "x".into(),
                path: "nope".into(),
                max_matches: 1
            }
        ),
        Reply::Failed { .. }
    ));
}

#[test]
fn empty_dir_removes_read_only_trees_but_keeps_the_dir() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().join("a/b");
    fs::create_dir_all(&locked).unwrap();
    fs::write(locked.join("f"), "x").unwrap();
    fs::write(dir.path().join(".hidden"), "x").unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o500)).unwrap();
    fs::set_permissions(dir.path().join("a"), fs::Permissions::from_mode(0o500)).unwrap();
    daimyo_exec::empty_dir(dir.path()).unwrap();
    assert!(dir.path().is_dir());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

fn landlock() -> bool {
    let abi = daimyo_exec::landlock_abi();
    if abi.is_none() {
        eprintln!("SKIP: this kernel enforces no Landlock");
    }
    abi.is_some()
}

fn shell(work: &Path, extra: &[&str], script: &str) -> std::process::Output {
    let mut cmd = Command::new(BIN);
    cmd.arg("shell").arg("--work").arg(work);
    for arg in extra {
        cmd.arg(arg);
    }
    cmd.arg("--")
        .arg(script)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[test]
fn shell_confines_writes_to_the_work_root_and_rw_dirs() {
    if !landlock() {
        return;
    }
    let (dir, work) = tree();
    let scratch = dir.path().join("scratch");
    fs::create_dir_all(&scratch).unwrap();
    let outside = dir.path().join("outside");
    let script = format!(
        "set -u; echo in > made.txt && echo ok-in; \
         echo s > {scratch}/s && echo ok-scratch; \
         cat {outside}/secret >/dev/null && echo ok-read; \
         echo x > {outside}/written 2>/dev/null && echo LEAK || echo denied-out; \
         rm -f {outside}/secret 2>/dev/null && echo LEAK || echo denied-rm",
        scratch = scratch.display(),
        outside = outside.display(),
    );
    let out = shell(
        &work,
        &["--rw", scratch.to_str().unwrap(), "--rw", "/dev"],
        &script,
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for want in ["ok-in", "ok-scratch", "ok-read", "denied-out", "denied-rm"] {
        assert!(stdout.contains(want), "missing {want}: {stdout}");
    }
    assert!(!stdout.contains("LEAK"), "{stdout}");
    assert!(work.join("made.txt").exists());
    assert!(!outside.join("written").exists());
    assert!(outside.join("secret").exists());
}

#[test]
fn shell_read_only_refuses_work_root_writes() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let out = shell(
        &work,
        &["--read-only", "--rw", "/dev"],
        "cat README && (echo x > new.txt 2>/dev/null && echo LEAK || echo denied)",
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("alpha") && stdout.contains("denied"),
        "{stdout}"
    );
    assert!(!work.join("new.txt").exists());
}

#[test]
fn shell_runs_in_cwd_and_refuses_escaping_cwd() {
    if !landlock() {
        return;
    }
    let (dir, work) = tree();
    let out = shell(
        &work,
        &["--cwd", "src/nested", "--rw", "/dev"],
        "pwd; exit 3",
    );
    assert_eq!(out.status.code(), Some(3));
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .trim_end()
            .ends_with("work/src/nested")
    );
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let out = shell(&work, &["--cwd", "escape"], "pwd");
    assert_eq!(out.status.code(), Some(EXIT_SETUP));
}

#[test]
fn shell_times_out_and_kills_background_jobs() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let out = shell(
        &work,
        &["--timeout-ms", "300", "--rw", "/dev"],
        "sleep 30 & echo $! > bg.pid; sleep 30",
    );
    assert_eq!(out.status.code(), Some(EXIT_TIMED_OUT));
    assert!(String::from_utf8_lossy(&out.stderr).contains(TIMEOUT_MARKER));
    let pid: i32 = fs::read_to_string(work.join("bg.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let alive = fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|stat| {
            !stat
                .rsplit_once(')')
                .unwrap()
                .1
                .trim_start()
                .starts_with('Z')
        })
        .unwrap_or(false);
    assert!(!alive, "background job {pid} survived the timeout");
    // A script that ends also takes its background jobs with it.
    let out = shell(
        &work,
        &["--rw", "/dev"],
        "sleep 30 & echo $! > bg2.pid; echo done",
    );
    assert_eq!(out.status.code(), Some(0));
    let pid: i32 = fs::read_to_string(work.join("bg2.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let alive = fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|stat| {
            !stat
                .rsplit_once(')')
                .unwrap()
                .1
                .trim_start()
                .starts_with('Z')
        })
        .unwrap_or(false);
    assert!(!alive, "background job {pid} outlived its script");
}

#[test]
fn op_serves_json_requests_under_confinement() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let run = |extra: &[&str], req: &Request| {
        use std::io::Write;
        let mut child = Command::new(BIN)
            .arg("op")
            .arg("--work")
            .arg(&work)
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(req).unwrap())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        serde_json::from_slice::<Reply>(&out.stdout).unwrap()
    };
    let write = Request::Write {
        path: "n/x".into(),
        content: b"x".to_vec(),
        expect: None,
    };
    assert_eq!(run(&[], &write), Reply::Written);
    assert!(matches!(
        run(&["--read-only"], &write),
        Reply::Failed { .. }
    ));
    assert_eq!(
        run(
            &["--read-only"],
            &Request::Read {
                path: "n/x".into(),
                max_bytes: 9
            }
        ),
        Reply::Content {
            content: b"x".to_vec()
        }
    );
}

mod target_ops {
    use super::*;
    use daimyo_exec::proto::{Entry, TargetReply, TargetRequest};
    use daimyo_exec::target;

    fn entry(path: &str, content: &str, executable: bool) -> Entry {
        Entry {
            path: path.into(),
            content: content.as_bytes().to_vec(),
            executable,
            link: None,
        }
    }

    fn scan(
        work: &Path,
        root: &str,
        names: &[&str],
        paths: &[&str],
    ) -> Vec<(String, u64, bool, Option<String>)> {
        match target::serve(
            work,
            TargetRequest::Scan {
                root: root.into(),
                skip_names: names.iter().map(|s| (*s).into()).collect(),
                skip_paths: paths.iter().map(|s| (*s).into()).collect(),
            },
            None,
        ) {
            TargetReply::Tree { entries, .. } => entries
                .into_iter()
                .map(|e| (e.path, e.size, e.executable, e.link))
                .collect(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn put_scan_pull_remove_follow_local_dir_semantics() {
        let (dir, work) = tree();
        // An absent root scans empty; a put creates it.
        assert!(scan(&work, "app", &[], &[]).is_empty());
        let put = target::serve(
            &work,
            TargetRequest::Put {
                root: "app".into(),
                entries: vec![
                    entry("src/main.rs", "fn main() {}\n", false),
                    entry("run.sh", "#!/bin/sh\n", true),
                    entry("target/debug/out", "built", false),
                    Entry {
                        path: "latest".into(),
                        content: Vec::new(),
                        executable: false,
                        link: Some("src/main.rs".into()),
                    },
                ],
            },
            None,
        );
        assert_eq!(put, TargetReply::Done);
        assert_eq!(
            scan(&work, "app", &["target"], &[]),
            [
                (
                    "latest".to_owned(),
                    0,
                    false,
                    Some("src/main.rs".to_owned())
                ),
                ("run.sh".to_owned(), 10, true, None),
                ("src/main.rs".to_owned(), 13, false, None),
            ]
        );
        assert_eq!(scan(&work, "app", &[], &["src"]).len(), 3);
        let TargetReply::Tree { entries, .. } = target::serve(
            &work,
            TargetRequest::Scan {
                root: "app".into(),
                skip_names: Vec::new(),
                skip_paths: Vec::new(),
            },
            None,
        ) else {
            panic!()
        };
        let main = entries.iter().find(|e| e.path == "src/main.rs").unwrap();
        // sha256("fn main() {}\n")
        assert_eq!(
            main.sha256,
            "536e506bb90914c243a12b397b9a998f85ae2cbd9ba02dfd03a9e155ca5ca0f4"
        );

        // A file in the way of a parent is replaced by a directory, a
        // directory in the way of a file by the file.
        assert_eq!(
            target::serve(
                &work,
                TargetRequest::Put {
                    root: "app".into(),
                    entries: vec![
                        entry("run.sh/inner", "x", false),
                        entry("src", "now a file", false)
                    ],
                },
                None
            ),
            TargetReply::Done
        );
        assert!(work.join("app/run.sh").is_dir());
        assert!(work.join("app/src").is_file());

        let pulled = target::serve(
            &work,
            TargetRequest::Pull {
                root: "app".into(),
                paths: vec!["latest".into(), "src".into(), "missing".into()],
            },
            None,
        );
        assert_eq!(
            pulled,
            TargetReply::Entries {
                entries: vec![
                    Entry {
                        path: "latest".into(),
                        content: Vec::new(),
                        executable: false,
                        link: Some("src/main.rs".into()),
                    },
                    entry("src", "now a file", false),
                ]
            }
        );
        assert_eq!(
            target::serve(
                &work,
                TargetRequest::Remove {
                    root: "app".into(),
                    paths: vec![
                        "run.sh/inner".into(),
                        "target/debug/out".into(),
                        "nope/x".into()
                    ],
                },
                None
            ),
            TargetReply::Done
        );
        assert!(!work.join("app/run.sh").exists(), "emptied directories go");
        assert!(!work.join("app/target").exists());

        // Nothing leaves the work root.
        symlink(dir.path().join("outside"), work.join("out")).unwrap();
        for req in [
            TargetRequest::Put {
                root: "out".into(),
                entries: vec![entry("x", "x", false)],
            },
            TargetRequest::Put {
                root: "app".into(),
                entries: vec![entry("../x", "x", false)],
            },
            TargetRequest::Pull {
                root: "../outside".into(),
                paths: vec!["secret".into()],
            },
        ] {
            assert!(
                matches!(
                    target::serve(&work, req.clone(), None),
                    TargetReply::Failed { .. }
                ),
                "{req:?}"
            );
        }
        // A link inside the root is content: a put through it replaces it.
        symlink(dir.path().join("outside"), work.join("app/via")).unwrap();
        target::serve(
            &work,
            TargetRequest::Put {
                root: "app".into(),
                entries: vec![entry("via/secret", "mine", false)],
            },
            None,
        );
        assert_eq!(
            fs::read_to_string(dir.path().join("outside/secret")).unwrap(),
            "secret alpha\n"
        );
        assert!(work.join("app/via").is_dir());
    }

    /// Path, hash and executable bit of every file, and how many were read.
    type Scan = (Vec<(String, String, bool)>, u64);

    /// One scan of the whole work root, as the server runs it.
    fn save_scan(work: &Path) -> Scan {
        let mut child = Command::new(BIN)
            .args(["target", "--work"])
            .arg(work)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write as _;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(br#"{"op":"scan","root":""}"#)
            .unwrap();
        let out = child.wait_with_output().unwrap();
        match serde_json::from_slice(&out.stdout).unwrap() {
            TargetReply::Tree { entries, read } => (
                entries
                    .into_iter()
                    .map(|e| (e.path, e.sha256, e.executable))
                    .collect(),
                read.unwrap(),
            ),
            other => panic!("{other:?}"),
        }
    }

    /// What a scan that reads every file finds.
    fn full_scan(work: &Path) -> Vec<(String, String, bool)> {
        let scan = TargetRequest::Scan {
            root: String::new(),
            skip_names: Vec::new(),
            skip_paths: Vec::new(),
        };
        match target::serve(work, scan, None) {
            TargetReply::Tree { entries, .. } => entries
                .into_iter()
                .map(|e| (e.path, e.sha256, e.executable))
                .collect(),
            other => panic!("{other:?}"),
        }
    }

    /// Lets the files get old enough to be trusted, then scans.
    fn settled_scan(work: &Path) -> Scan {
        std::thread::sleep(std::time::Duration::from_millis(2_300));
        save_scan(work)
    }

    fn bash(work: &Path, script: &str) {
        let status = Command::new("bash")
            .args(["-ec", script])
            .current_dir(work)
            .status()
            .unwrap();
        assert!(status.success(), "{script}");
    }

    #[test]
    fn a_scan_after_no_change_reads_no_file() {
        if daimyo_exec::landlock_abi().is_none() {
            eprintln!("skipping: no Landlock");
            return;
        }
        let (_dir, work) = tree();
        let (files, read) = settled_scan(&work);
        assert_eq!(read, files.len() as u64);
        assert_eq!(save_scan(&work), (files, 0));
    }

    #[test]
    fn a_scan_finds_every_change_after_a_known_state() {
        if daimyo_exec::landlock_abi().is_none() {
            eprintln!("skipping: no Landlock");
            return;
        }
        let changes = [
            (
                "an edit of the same size with its old time",
                "touch -r a t; printf B > a; touch -r t a; rm t",
            ),
            ("a mode change", "chmod +x a"),
            ("a deletion", "rm a"),
            ("a new file", "printf new > untracked"),
            ("two files swapped", "mv a t; mv b a; mv t b"),
            ("a directory swapped", "mv d t; mv e d; mv t e"),
            ("a file replaced by a link", "rm a; ln -s b a"),
            (
                "a restored old copy",
                "cp -p a t; printf C > a; mv t a; printf D > b",
            ),
        ];
        let (_dir, work) = tree();
        for (what, script) in changes {
            bash(
                &work,
                "rm -rf ./*; mkdir d e; printf A > a; printf b > b; printf 1 > d/f; printf 2 > e/f",
            );
            settled_scan(&work);
            assert_eq!(save_scan(&work).1, 0, "{what}: known before");
            let before = full_scan(&work);
            bash(&work, script);
            let (files, _) = save_scan(&work);
            assert_ne!(files, before, "{what}");
            assert_eq!(files, full_scan(&work), "{what}");
        }
    }

    /// A process that outlives its command writes between and during scans.
    #[test]
    fn a_scan_never_keeps_a_file_that_may_still_change() {
        if daimyo_exec::landlock_abi().is_none() {
            eprintln!("skipping: no Landlock");
            return;
        }
        let (_dir, work) = tree();
        // Just written: read again until it is old enough.
        fs::write(work.join("log"), "1").unwrap();
        save_scan(&work);
        assert!(save_scan(&work).1 >= 1);

        // Mapped: writes through the mapping need not move the ctime.
        fs::write(work.join("mapped"), "a".repeat(4096)).unwrap();
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(work.join("mapped"))
            .unwrap();
        // SAFETY: a fresh shared mapping of one page of an open file.
        let page = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                std::os::fd::AsRawFd::as_raw_fd(&file),
                0,
            )
        };
        assert_ne!(page, libc::MAP_FAILED);
        let page = page.cast::<u8>();
        // SAFETY: inside the mapping, which lives until the munmap.
        unsafe { page.write_volatile(b'b') };
        let (first, _) = settled_scan(&work);
        assert_eq!(first, full_scan(&work));
        unsafe { page.write_volatile(b'c') };
        let (second, read) = save_scan(&work);
        assert_eq!(read, 1, "the mapped file alone");
        assert_ne!(second, first);
        unsafe {
            page.write_volatile(b'd');
            libc::munmap(page.cast(), 4096);
        }
        let (third, _) = save_scan(&work);
        assert_ne!(third, second);
        assert_eq!(third, full_scan(&work));
    }

    #[test]
    fn a_damaged_record_makes_a_scan_read_every_file() {
        if daimyo_exec::landlock_abi().is_none() {
            eprintln!("skipping: no Landlock");
            return;
        }
        let (dir, work) = tree();
        let (files, read) = settled_scan(&work);
        let records = dir.path().join(".daimyo-hashes");
        let record = fs::read_dir(&records).unwrap().next().unwrap().unwrap();
        let whole = fs::read(record.path()).unwrap();
        for damaged in [&whole[..whole.len() / 2], b""] {
            fs::write(record.path(), damaged).unwrap();
            assert_eq!(save_scan(&work), (files.clone(), read));
        }
        // Without a place for the record a scan still works.
        fs::remove_dir_all(&records).unwrap();
        fs::write(&records, "in the way").unwrap();
        assert_eq!(save_scan(&work), (files, read));

        // No member command can write the record.
        fs::remove_file(&records).unwrap();
        save_scan(&work);
        let out = shell(&work, &[], "echo {} > ../.daimyo-hashes/forged");
        assert!(!out.status.success(), "{out:?}");
    }

    #[test]
    fn the_target_mode_refuses_writes_when_read_only() {
        let (_dir, work) = tree();
        let run = |extra: &[&str], body: &str| {
            let mut child = Command::new(BIN)
                .args(["target", "--work"])
                .arg(&work)
                .args(extra)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            use std::io::Write as _;
            child
                .stdin
                .take()
                .unwrap()
                .write_all(body.as_bytes())
                .unwrap();
            let out = child.wait_with_output().unwrap();
            serde_json::from_slice::<TargetReply>(&out.stdout).unwrap()
        };
        let put = r#"{"op":"put","root":"app","entries":[{"path":"a","content":"eA=="}]}"#;
        assert!(matches!(
            run(&["--read-only"], put),
            TargetReply::Failed { .. }
        ));
        if daimyo_exec::landlock_abi().is_none() {
            eprintln!("skipping the confined half: no Landlock");
            return;
        }
        assert_eq!(run(&[], put), TargetReply::Done);
        assert_eq!(fs::read_to_string(work.join("app/a")).unwrap(), "x");
    }
}

#[test]
fn marker_precedes_all_slot_access_and_is_not_member_writable() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join(".daimyo-slot");
    let work = dir.path().join("work");
    let run = |mode: &str| {
        let mut cmd = Command::new(BIN);
        cmd.arg(mode)
            .arg(&marker)
            .arg(r#"{"sandbox":"x","slot":0,"binding":7}"#);
        cmd
    };
    for value in [None, Some(r#"{"sandbox":"x","slot":0,"binding":8}"#)] {
        if let Some(v) = value {
            fs::write(&marker, v).unwrap();
        }
        for op in [
            "shell",
            "op",
            "target",
            "start-job",
            "read-job",
            "stop-job",
            "archive",
        ] {
            assert_eq!(
                run("check-slot")
                    .args([op, "--work"])
                    .arg(&work)
                    .status()
                    .unwrap()
                    .code(),
                Some(daimyo_exec::marker::LOST)
            );
            assert!(!work.exists());
        }
    }
    assert!(run("mark-slot").status().unwrap().success());
    assert!(run("check-slot").status().unwrap().success());
    if daimyo_exec::landlock_abi().is_none() {
        eprintln!("no Landlock");
        return;
    }
    let status=run("check-slot").args(["shell","--work"]).arg(&work).args(["--", "touch mine || exit 1; echo bad > ../.daimyo-slot && exit 2; mv mine ../.daimyo-slot && exit 3; rm ../.daimyo-slot && exit 4; exit 0"]).status().unwrap();
    assert!(status.success());
    assert!(run("check-slot").status().unwrap().success());
}
