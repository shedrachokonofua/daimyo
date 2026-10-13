//! Fetches a task's file inputs into `/workspace/inputs` before the agent
//! starts (§11c.2).
//!
//! The engine passes a list of presigned GETs and the relative path each
//! lands at. Every path is checked to stay inside the destination, so a
//! `..` segment cannot write elsewhere in the workspace.

use std::path::{Component, Path, PathBuf};

use url::Url;

use crate::error::Error;

/// One file to fetch.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
pub struct InputFile {
    /// A presigned GET for the object.
    pub url: Url,
    /// Where it lands, relative to the inputs directory.
    pub path: String,
}

/// Runs `inputs --list <json> --dir <path>`.
pub async fn inputs_command(args: &[String]) -> std::result::Result<(), Error> {
    let (list, dir) = parse(args)?;
    let files: Vec<InputFile> =
        serde_json::from_str(&list).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    for file in &files {
        let target = safe_join(&dir, &file.path)?;
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| {
                Error::SnapshotRequest(format!("creating {}: {error}", parent.display()))
            })?;
        }
        download(&file.url, &target).await?;
    }
    tracing::info!(count = files.len(), dir = %dir.display(), "fetched file inputs");
    Ok(())
}

/// `--list` is the JSON list; `--dir` is where the files land.
fn parse(args: &[String]) -> std::result::Result<(String, PathBuf), Error> {
    let mut list = None;
    let mut dir = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--list" => list = rest.next().cloned(),
            "--dir" => dir = rest.next().cloned(),
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown inputs argument {other}"
                )));
            }
        }
    }
    let list = list.ok_or_else(|| Error::SnapshotRequest("inputs requires --list".to_owned()))?;
    let dir = dir.ok_or_else(|| Error::SnapshotRequest("inputs requires --dir".to_owned()))?;
    Ok((list, PathBuf::from(dir)))
}

/// Joins `path` onto `dir`, refusing anything that escapes `dir`.
fn safe_join(dir: &Path, path: &str) -> std::result::Result<PathBuf, Error> {
    if path.is_empty() || path.starts_with('/') {
        return Err(Error::SnapshotRequest(format!(
            "input path {path:?} must be relative"
        )));
    }
    if path
        .split('/')
        .any(|segment| segment.is_empty() || segment == "..")
    {
        return Err(Error::SnapshotRequest(format!(
            "input path {path:?} escapes the inputs directory"
        )));
    }
    let mut out = dir.to_path_buf();
    for component in Path::new(path).components() {
        match component {
            Component::Normal(part) => out.push(part),
            _ => {
                return Err(Error::SnapshotRequest(format!(
                    "input path {path:?} escapes the inputs directory"
                )));
            }
        }
    }
    Ok(out)
}

/// Downloads `url` into `target`.
async fn download(url: &Url, target: &Path) -> std::result::Result<(), Error> {
    let response = reqwest::get(url.clone())
        .await
        .map_err(|error| Error::SnapshotRequest(format!("fetching {url}: {error}")))?;
    if !response.status().is_success() {
        return Err(Error::SnapshotRequest(format!(
            "fetching {url}: {}",
            response.status()
        )));
    }
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;
    let mut file = tokio::fs::File::create(target).await.map_err(|error| {
        Error::SnapshotRequest(format!("creating {}: {error}", target.display()))
    })?;
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|error| Error::SnapshotRequest(format!("reading {url}: {error}")))?;
        file.write_all(&chunk).await.map_err(|error| {
            Error::SnapshotRequest(format!("writing {}: {error}", target.display()))
        })?;
    }
    file.flush().await.map_err(|error| {
        Error::SnapshotRequest(format!("flushing {}: {error}", target.display()))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn downloads_streamed_input_exactly() {
        use axum::{Router, body::Body, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/input", listener.local_addr().unwrap())).unwrap();
        let app = Router::new().route(
            "/input",
            get(|| async {
                Body::from_stream(futures_util::stream::iter((0..128).map(|_| {
                    Ok::<_, std::io::Error>(bytes::Bytes::from(vec![0xa5; 64 * 1024]))
                })))
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let target = std::env::temp_dir().join(format!("daimyo-input-{}", ulid::Ulid::generate()));
        download(&url, &target).await.unwrap();
        use std::io::Read;
        let mut file = std::fs::File::open(&target).unwrap();
        let mut buffer = [0; 64 * 1024];
        let mut bytes = 0;
        loop {
            let read = file.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            assert!(buffer[..read].iter().all(|byte| *byte == 0xa5));
            bytes += read;
        }
        assert_eq!(bytes, 128 * 64 * 1024);
        std::fs::remove_file(target).unwrap();
        server.abort();
    }

    #[test]
    fn a_relative_path_lands_inside_the_directory() {
        let joined = safe_join(Path::new("/workspace/inputs"), "notes/a.txt").unwrap();
        assert_eq!(joined, Path::new("/workspace/inputs/notes/a.txt"));
    }

    #[test]
    fn dotdot_and_absolute_paths_are_refused() {
        for path in ["../secret", "/etc/passwd", "notes/../../secret", "a//b"] {
            assert!(
                safe_join(Path::new("/workspace/inputs"), path).is_err(),
                "{path}"
            );
        }
    }
}
