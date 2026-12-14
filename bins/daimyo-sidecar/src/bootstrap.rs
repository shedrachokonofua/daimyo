//! Combined pod bootstrap subcommand (`daimyo-sidecar bootstrap`).
//!
//! Collapses up to four sequential Kata init containers (`restore-workspace`,
//! `restore-journal`, `fetch-memory`, `fetch-inputs`) into a single init
//! container. Memory document fetches run concurrently with workspace/journal
//! restore (disjoint directories `/memory` vs `/workspace`), and turn file
//! inputs land in `/workspace/inputs` immediately after workspace restore
//! finishes so they can never be overwritten by an unpacked archive.

use std::path::PathBuf;

use url::Url;

use crate::error::Error;
use crate::inputs;
use crate::journal;
use crate::snapshot;

/// Parsed arguments for `daimyo-sidecar bootstrap`.
struct BootstrapArgs {
    restore_url: Option<Url>,
    journal_manifest: Option<Url>,
    journal_objects: Vec<Url>,
    workspace_dir: PathBuf,
    memory_list: Option<String>,
    memory_list_file: Option<String>,
    memory_dir: PathBuf,
    inputs_list: Option<String>,
    inputs_list_file: Option<String>,
    inputs_dir: PathBuf,
}

/// Runs the combined `bootstrap` init command.
pub async fn bootstrap_command(args: &[String]) -> Result<(), Error> {
    let parsed = parse(args)?;
    let spool = snapshot::spool_dir();

    let memory_files = if parsed.memory_list.is_some() || parsed.memory_list_file.is_some() {
        Some(inputs::load_payload_arg(
            parsed.memory_list.as_deref(),
            parsed.memory_list_file.as_deref(),
        )?)
    } else {
        None
    };
    let input_files = if parsed.inputs_list.is_some() || parsed.inputs_list_file.is_some() {
        Some(inputs::load_payload_arg(
            parsed.inputs_list.as_deref(),
            parsed.inputs_list_file.as_deref(),
        )?)
    } else {
        None
    };

    let workspace_step = async {
        if let Some(url) = &parsed.restore_url {
            let result = snapshot::restore(url, &parsed.workspace_dir, &spool).await?;
            tracing::info!(
                bytes = result.bytes,
                sha256 = %result.sha256,
                dir = %parsed.workspace_dir.display(),
                "bootstrap restored workspace"
            );
        }
        if let Some(manifest) = &parsed.journal_manifest {
            let summary = journal::restore_journal(
                manifest,
                &parsed.journal_objects,
                &parsed.workspace_dir,
                &spool,
            )
            .await?;
            tracing::info!(
                objects = summary.objects,
                bytes = summary.bytes,
                dir = %parsed.workspace_dir.display(),
                "bootstrap restored journal"
            );
        }
        if let Some(payload) = &input_files {
            inputs::fetch_payload(payload, &parsed.inputs_dir).await?;
            tracing::info!(
                count = payload.files.len(),
                slots = payload.verified_slots.len(),
                dir = %parsed.inputs_dir.display(),
                "bootstrap fetched file inputs"
            );
        }
        Ok::<_, Error>(())
    };

    let memory_step = async {
        if let Some(payload) = &memory_files {
            inputs::fetch_payload(payload, &parsed.memory_dir).await?;
            tracing::info!(
                count = payload.files.len(),
                dir = %parsed.memory_dir.display(),
                "bootstrap fetched memory documents"
            );
        }
        Ok::<_, Error>(())
    };

    // Memory documents live under `/memory` while workspace restore and inputs
    // write under `/workspace`, so both pipelines run in parallel.
    tokio::try_join!(workspace_step, memory_step)?;
    Ok(())
}

fn parse(args: &[String]) -> Result<BootstrapArgs, Error> {
    let mut parsed = BootstrapArgs {
        restore_url: None,
        journal_manifest: None,
        journal_objects: Vec::new(),
        workspace_dir: snapshot::workspace_dir(),
        memory_list: None,
        memory_list_file: None,
        memory_dir: PathBuf::from(daimyo_types::memory::MEMORY_ROOT),
        inputs_list: None,
        inputs_list_file: None,
        inputs_dir: snapshot::workspace_dir().join("inputs"),
    };
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let next = |flag: &str, iter: &mut std::slice::Iter<'_, String>| -> Result<String, Error> {
            iter.next()
                .cloned()
                .ok_or_else(|| Error::SnapshotRequest(format!("bootstrap {flag} requires a value")))
        };
        match arg.as_str() {
            "--restore-url" => {
                parsed.restore_url = Some(parse_http_url(&next("--restore-url", &mut rest)?)?);
            }
            "--journal-manifest" => {
                parsed.journal_manifest =
                    Some(parse_http_url(&next("--journal-manifest", &mut rest)?)?);
            }
            "--journal-object" => {
                parsed
                    .journal_objects
                    .push(parse_http_url(&next("--journal-object", &mut rest)?)?);
            }
            "--workspace-dir" => {
                parsed.workspace_dir = PathBuf::from(next("--workspace-dir", &mut rest)?);
            }
            "--memory-list" => {
                parsed.memory_list = Some(next("--memory-list", &mut rest)?);
            }
            "--memory-list-file" => {
                parsed.memory_list_file = Some(next("--memory-list-file", &mut rest)?);
            }
            "--memory-dir" => {
                parsed.memory_dir = PathBuf::from(next("--memory-dir", &mut rest)?);
            }
            "--inputs-list" => {
                parsed.inputs_list = Some(next("--inputs-list", &mut rest)?);
            }
            "--inputs-list-file" => {
                parsed.inputs_list_file = Some(next("--inputs-list-file", &mut rest)?);
            }
            "--inputs-dir" => {
                parsed.inputs_dir = PathBuf::from(next("--inputs-dir", &mut rest)?);
            }
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown bootstrap argument {other}"
                )));
            }
        }
    }
    Ok(parsed)
}

fn parse_http_url(raw: &str) -> Result<Url, Error> {
    let url: Url = raw
        .parse()
        .map_err(|error: url::ParseError| Error::SnapshotRequest(error.to_string()))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::SnapshotRequest(
            "bootstrap url must be http(s)".to_owned(),
        ));
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::TcpListener;

    use super::*;

    fn serve_once(routes: Vec<(String, Vec<u8>)>) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let expected = routes.len();
        let handle = std::thread::spawn(move || {
            for _ in 0..expected {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0_u8; 4096];
                let n = std::io::Read::read(&mut stream, &mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                let body = routes
                    .iter()
                    .find(|(route, _)| route == path)
                    .map(|(_, body)| body.as_slice())
                    .unwrap_or(b"");
                let status = if routes.iter().any(|(route, _)| route == path) {
                    "200 OK"
                } else {
                    "404 Not Found"
                };
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                stream.write_all(body).unwrap();
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn bootstrap_runs_restore_memory_and_inputs_in_one_invocation() {
        let base =
            std::env::temp_dir().join(format!("daimyo-bootstrap-{}", ulid::Ulid::generate()));
        let src = base.join("src");
        let spool = base.join("spool");
        let ws = base.join("ws");
        let mem = base.join("mem");
        let inputs_dir = ws.join("inputs");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("repo.txt"), b"from-snapshot").unwrap();
        let packed = crate::archive::pack(&src, &spool).unwrap();
        let archive_bytes = std::fs::read(&packed.path).unwrap();
        packed.remove();

        let (origin, server) = serve_once(vec![
            ("/ws.tar.zst".to_owned(), archive_bytes),
            ("/mem.md".to_owned(), b"remember this".to_vec()),
            ("/in.txt".to_owned(), b"turn input".to_vec()),
        ]);
        let mem_list =
            serde_json::json!([{"url": format!("{origin}/mem.md"), "path": "notes/a.md"}])
                .to_string();
        let in_list =
            serde_json::json!([{"url": format!("{origin}/in.txt"), "path": "prompt.txt"}])
                .to_string();

        bootstrap_command(&[
            "--restore-url".to_owned(),
            format!("{origin}/ws.tar.zst"),
            "--workspace-dir".to_owned(),
            ws.to_str().unwrap().to_owned(),
            "--memory-list".to_owned(),
            mem_list,
            "--memory-dir".to_owned(),
            mem.to_str().unwrap().to_owned(),
            "--inputs-list".to_owned(),
            in_list,
            "--inputs-dir".to_owned(),
            inputs_dir.to_str().unwrap().to_owned(),
        ])
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(
            std::fs::read(ws.join("repo.txt")).unwrap(),
            b"from-snapshot"
        );
        assert_eq!(
            std::fs::read(mem.join("notes/a.md")).unwrap(),
            b"remember this"
        );
        assert_eq!(
            std::fs::read(inputs_dir.join("prompt.txt")).unwrap(),
            b"turn input"
        );
        let _ = std::fs::remove_dir_all(&base);
    }
}
