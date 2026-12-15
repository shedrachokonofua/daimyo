//! The memory search indexer (§11c.3).
//!
//! A store created with `search: true` has its changed documents chunked and
//! embedded into `memory_chunks`. This loop does that: one replica holds
//! [`LockKey::Memory`] and works through the documents whose
//! `indexed_version` lags their `current_version`, so the rows themselves are
//! the queue — a crash, a lost lock or a replica restart resumes the work
//! instead of losing it.
//!
//! A document the embedder could not be reached for is indexed with empty
//! vectors and counted `degraded`: full text still finds it, and its next
//! write tries the embedder again. Search degrades the same way rather than
//! failing (§11c.3).
//!
//! The bucket and embedding helpers at the bottom are shared with
//! [`crate::memory_dream`]; both read version bodies and archive objects out
//! of the org bucket the same way `memory.rs` does.
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration as StdDuration;

use bytes::Bytes;
use daimyo_store::LockKey;
use daimyo_store::memory as rows;
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::deps::EngineDeps;

/// How long a chunk is, in characters, before the embedder sees it.
const CHUNK_CHARS: usize = 1600;

/// How many characters neighbouring chunks share, so a sentence the boundary
/// splits is still found by either.
const CHUNK_OVERLAP: usize = 200;

/// Most chunks one document is split into. A longer document is indexed up to
/// this many chunks; the rest is left out and logged, since a memory store
/// holds notes rather than books.
const MAX_CHUNKS: usize = 64;

/// How long a replica waits when another one holds the lock.
const RETRY: StdDuration = StdDuration::from_secs(5);

/// How long one round may spend reading turns into the recall index before
/// the memory documents get their turn again.
const RECALL_BUDGET: StdDuration = StdDuration::from_secs(20);

/// Runs the indexer loop until `shutdown`.
///
/// The lock is taken per round and released after it, the way the schedule
/// loop does (§12.6): a replica that loses its database session stops within a
/// round and another takes over.
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    let interval = deps.cfg.memory_index_interval;
    // Whether this process has looked for turns the queue never got.
    let mut backlog_queued = false;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let guard = match deps.store.try_advisory_lock(LockKey::Memory).await {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
            Err(err) => {
                warn!(error = %err, "the memory lock failed");
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
        };
        tokio::select! {
            () = guard.lost() => {
                warn!("the memory lock was lost; abandoning this round");
                continue;
            }
            () = shutdown.cancelled() => {
                let _ = guard.release().await;
                return;
            }
            indexed = index_pending(&deps, deps.cfg.memory_index_batch) => {
                if indexed > 0 {
                    tracing::debug!(indexed, "indexed memory documents");
                }
                // The round also settles dreams a crashed apply left behind
                // and fails those a dropped start did, under the same lock
                // (§11c.3).
                let settled = crate::memory_dream::reconcile_applying(&deps).await;
                if settled > 0 {
                    tracing::info!(settled, "settled interrupted memory applies");
                }
                let failed = crate::memory_dream::reconcile_pending(&deps).await;
                if failed > 0 {
                    tracing::info!(failed, "failed interrupted memory starts");
                }
                // And reads the finished turns the recall index owes, under
                // the same lock and by the same embedder (§11c.3).
                if !backlog_queued {
                    let queued = crate::recall::queue_backlog(&deps).await;
                    backlog_queued = true;
                    if queued > 0 {
                        tracing::info!(queued, "queued finished turns the recall index lacks");
                    }
                }
                let (turns, healed) =
                    crate::recall::round(&deps, deps.cfg.memory_index_batch, RECALL_BUDGET).await;
                if turns > 0 || healed > 0 {
                    tracing::debug!(turns, healed, "indexed turns for recall");
                }
            }
        }
        if guard.release().await.is_err() {
            warn!("releasing the memory lock failed");
        }
        sleep_or_shutdown(&shutdown, interval).await;
    }
}

/// Indexes the documents that changed, one round. Returns how many it indexed.
///
/// One document that fails is logged and left for the next round: its
/// `indexed_version` still lags, so nothing has to be remembered about it.
pub async fn index_pending(deps: &EngineDeps, limit: i64) -> u64 {
    let owed = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the memory indexer could not open a transaction");
                return 0;
            }
        };
        match rows::list_unindexed(&mut tx, limit).await {
            Ok(owed) => owed,
            Err(err) => {
                warn!(error = %err, "the memory indexer could not list documents");
                return 0;
            }
        }
    };
    let mut indexed = 0;
    for document in &owed {
        match index_one(deps, document).await {
            Ok(true) => indexed += 1,
            Ok(false) => {}
            Err(err) => {
                let error = problem_text(&err);
                warn!(
                    error,
                    org = %document.org_id,
                    store = %document.store,
                    path = %document.path,
                    "a memory document was not indexed; the next round retries"
                );
            }
        }
    }
    indexed
}

/// Indexes one document, or removes its chunks when it is deleted.
///
/// Returns whether anything was written. The version recorded as indexed is
/// the one this pass read, so a document that changed while it was embedded is
/// picked up again rather than marked current. A deleted document is
/// recorded at version zero, which is what takes it out of the queue: it has
/// no chunks left, and a later write of the path is ahead of zero again.
async fn index_one(deps: &EngineDeps, document: &rows::Unindexed) -> Result<bool, Problem> {
    let Ok(org) = OrgName::new(document.org_id.clone()) else {
        return Ok(false);
    };
    let version = document.current_version;
    if document.deleted {
        deps.search
            .delete_memory_doc(crate::search::MemoryDocKey {
                org: document.org_id.clone(),
                store: document.store.clone(),
                namespace: document.namespace.clone(),
                path: document.path.clone(),
                version,
            })
            .await?;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::set_indexed(
            &mut tx,
            &document.org_id,
            &document.store,
            &document.namespace,
            &document.path,
            0,
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        deps.metrics.observe_memory_index(org.as_str(), "deleted");
        return Ok(true);
    }
    let loaded = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let current = rows::get_document(
            &mut tx,
            &document.org_id,
            &document.store,
            &document.namespace,
            &document.path,
        )
        .await
        .map_err(unavailable)?;
        let store_row = rows::get_store(&mut tx, &document.org_id, &document.store)
            .await
            .map_err(unavailable)?;
        match (current, store_row) {
            (Some(current), Some(store_row)) if !current.deleted => current.sha256.map(|sha| {
                (
                    sha,
                    current.current_version,
                    current.updated_at,
                    store_row.project,
                    store_row.owner,
                )
            }),
            // Deleted or gone between the listing and here: the next round
            // sees the tombstone and removes the chunks.
            _ => None,
        }
    };
    let Some((sha, current_version, updated_at, project, owner)) = loaded else {
        return Ok(false);
    };
    let body = version_body(deps, &org, &document.store, &sha).await?;
    let text = String::from_utf8_lossy(&body).into_owned();
    let outcome = deps
        .search
        .index_memory_doc(crate::search::MemoryIndexDoc {
            org: document.org_id.clone(),
            store: document.store.clone(),
            namespace: document.namespace.clone(),
            project,
            owner,
            path: document.path.clone(),
            version: current_version,
            content_sha256: sha,
            text,
            updated_at,
        })
        .await?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    rows::set_indexed(
        &mut tx,
        &document.org_id,
        &document.store,
        &document.namespace,
        &document.path,
        current_version,
    )
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    deps.metrics.observe_memory_index(
        org.as_str(),
        if outcome == crate::search::IndexOutcome::Degraded {
            "degraded"
        } else {
            "indexed"
        },
    );
    Ok(true)
}

/// Splits a document into the chunks the index stores (§11c.3).
///
/// Paragraphs are the unit: they are packed until a chunk reaches
/// [`CHUNK_CHARS`], and each chunk after the first starts with the
/// [`CHUNK_OVERLAP`] characters the previous one ended with, so a sentence the
/// boundary splits is in both. A paragraph longer than a chunk is split at its
/// line boundaries, and a line longer than a chunk at character boundaries.
pub fn chunk(text: &str) -> Vec<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    for block in blocks(text) {
        if !current.is_empty() && current.len() + block.len() + 1 > CHUNK_CHARS {
            let finished = std::mem::take(&mut current);
            let overlap = tail(&finished, CHUNK_OVERLAP);
            chunks.push(finished);
            if chunks.len() == MAX_CHUNKS {
                return chunks;
            }
            current = overlap;
        }
        if !current.is_empty() {
            current.push('\n');
        }
        current.push_str(&block);
    }
    if !current.trim().is_empty() && chunks.len() < MAX_CHUNKS {
        chunks.push(current);
    }
    if chunks.len() == MAX_CHUNKS {
        tracing::debug!(
            chars = text.len(),
            "a memory document was truncated to its first chunks"
        );
    }
    chunks
}

/// The blocks a document is packed from: paragraphs, and the lines and
/// character runs a paragraph too long for one chunk is cut into.
fn blocks(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for paragraph in text.split("\n\n") {
        let paragraph = paragraph.trim();
        if paragraph.is_empty() {
            continue;
        }
        if paragraph.len() <= CHUNK_CHARS {
            out.push(paragraph.to_owned());
            continue;
        }
        let mut line_block = String::new();
        for line in paragraph.lines() {
            if line.len() > CHUNK_CHARS {
                if !line_block.is_empty() {
                    out.push(std::mem::take(&mut line_block));
                }
                out.extend(hard_split(line));
                continue;
            }
            if !line_block.is_empty() && line_block.len() + line.len() + 1 > CHUNK_CHARS {
                out.push(std::mem::take(&mut line_block));
            }
            if !line_block.is_empty() {
                line_block.push('\n');
            }
            line_block.push_str(line);
        }
        if !line_block.is_empty() {
            out.push(line_block);
        }
    }
    out
}

/// Cuts a run longer than a chunk at character boundaries.
fn hard_split(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut start = 0;
    let chars: Vec<char> = text.chars().collect();
    while start < chars.len() {
        let end = (start + CHUNK_CHARS).min(chars.len());
        out.push(chars[start..end].iter().collect());
        if end == chars.len() {
            break;
        }
        start = end.saturating_sub(CHUNK_OVERLAP);
    }
    out
}

/// The last `count` characters of `text`, on a character boundary.
fn tail(text: &str, count: usize) -> String {
    if text.len() <= count {
        return text.to_owned();
    }
    let chars: Vec<char> = text.chars().collect();
    chars[chars.len().saturating_sub(count)..].iter().collect()
}

/// Sleeps for `duration` unless the shutdown is asked for first.
async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: StdDuration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = tokio::time::sleep(duration) => {}
    }
}

/// Reads one content-addressed version body from the org bucket (§11c.3).
pub(crate) async fn version_body(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    sha256: &str,
) -> Result<Bytes, Problem> {
    let key = daimyo_types::memory::version_key(store, sha256);
    read_object_in(deps, org, &key).await?.ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail("the version body is not in the org bucket")
    })
}

/// Reads one object of the org bucket; `None` when it is absent.
pub(crate) async fn read_object_in(
    deps: &EngineDeps,
    org: &OrgName,
    key: &str,
) -> Result<Option<Bytes>, Problem> {
    let archive = deps
        .archive
        .as_ref()
        .ok_or_else(|| Problem::new(ProblemKind::Unavailable).with_detail(NO_STORAGE))?;
    daimyo_archive::journal::read_object(archive.stores(), &org_bucket(deps, org).await?, key)
        .await
        .map_err(unavailable)
}

/// Reads one archived JSON Lines object of the org bucket as plain text,
/// compressed or written before compression (§15.1); `None` when it is absent.
pub(crate) async fn read_jsonl_in(
    deps: &EngineDeps,
    org: &OrgName,
    key: &str,
) -> Result<Option<Bytes>, Problem> {
    let archive = deps
        .archive
        .as_ref()
        .ok_or_else(|| Problem::new(ProblemKind::Unavailable).with_detail(NO_STORAGE))?;
    daimyo_archive::read_jsonl(archive.stores(), &org_bucket(deps, org).await?, key)
        .await
        .map_err(unavailable)
}

/// The org's bucket and the object store that serves it (§15.1).
pub(crate) async fn org_objects(
    deps: &EngineDeps,
    org: &OrgName,
) -> Result<(String, Arc<object_store::aws::AmazonS3>), Problem> {
    let bucket = org_bucket(deps, org).await?;
    let archive = deps
        .archive
        .as_ref()
        .ok_or_else(|| Problem::new(ProblemKind::Unavailable).with_detail(NO_STORAGE))?;
    let objects = archive.stores().for_bucket(&bucket).map_err(unavailable)?;
    Ok((bucket, objects))
}

/// The org's bucket, from its mirrored spec (§15.1).
async fn org_bucket(deps: &EngineDeps, org: &OrgName) -> Result<String, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = daimyo_store::orgs::get(&mut tx, org.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("organization {org} not found"))
        })?;
    row.spec
        .get("storage")
        .and_then(|storage| storage.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail(format!("organization {org} has no storage bucket"))
        })
}

/// Embeds the chunks through the broker's gateway (§11c.3).
///
/// Returns one vector per text, or no vectors at all when the embedder could
/// not be reached or answered the wrong count: the caller then indexes with
/// empty vectors and counts `degraded`, leaving the chunks searchable by full
/// text alone.
pub(crate) async fn embed_texts(deps: &EngineDeps, texts: &[String]) -> Vec<Vec<f32>> {
    if texts.is_empty() {
        return Vec::new();
    }
    match deps
        .broker
        .embed(&deps.cfg.memory_embedding_model, texts)
        .await
    {
        Ok(vectors) if vectors.len() == texts.len() => vectors,
        Ok(vectors) => {
            warn!(
                expected = texts.len(),
                answered = vectors.len(),
                "the embedding gateway answered the wrong number of vectors"
            );
            Vec::new()
        }
        Err(err) => {
            warn!(error = %err, "the embedding gateway was not reached");
            Vec::new()
        }
    }
}

/// This deployment stores nothing in a bucket.
const NO_STORAGE: &str = "this deployment has no object storage";

/// The `unavailable` problem for a storage or database error.
fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

/// The message of a problem: its detail, or its title when it carries none.
fn problem_text(problem: &Problem) -> String {
    problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_document_is_one_chunk() {
        assert_eq!(chunk("a note"), vec!["a note".to_owned()]);
        assert_eq!(chunk("   "), Vec::<String>::new());
        assert_eq!(chunk(""), Vec::<String>::new());
    }

    #[test]
    fn paragraphs_are_packed_up_to_the_chunk_size() {
        let text = (0..10)
            .map(|index| format!("paragraph {index} {}", "x".repeat(200)))
            .collect::<Vec<_>>()
            .join("\n\n");
        let chunks = chunk(&text);
        assert!(chunks.len() > 1, "a long document is split: {chunks:?}");
        for chunk in &chunks {
            assert!(
                chunk.len() <= CHUNK_CHARS + CHUNK_OVERLAP + 1,
                "a chunk stays within the bound: {}",
                chunk.len()
            );
        }
    }

    #[test]
    fn neighbouring_chunks_share_their_boundary() {
        let first = "alpha ".repeat(300);
        let second = "omega ".repeat(10);
        let chunks = chunk(&format!("{first}\n\n{second}"));
        assert!(chunks.len() >= 2, "{chunks:?}");
        let overlap = tail(&chunks[0], CHUNK_OVERLAP);
        assert!(
            chunks[1].starts_with(&overlap),
            "the next chunk starts with the previous one's tail"
        );
    }

    #[test]
    fn a_paragraph_longer_than_a_chunk_is_cut_at_lines() {
        let paragraph = (0..40)
            .map(|index| format!("line {index} {}", "y".repeat(80)))
            .collect::<Vec<_>>()
            .join("\n");
        let chunks = chunk(&paragraph);
        assert!(chunks.len() > 1);
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.len() <= CHUNK_CHARS + CHUNK_OVERLAP + 1)
        );
    }

    #[test]
    fn one_long_line_is_cut_at_characters() {
        let line = "z".repeat(CHUNK_CHARS * 3);
        let pieces = hard_split(&line);
        assert!(pieces.len() >= 3, "{pieces:?}");
        assert!(
            pieces
                .iter()
                .all(|piece| piece.chars().count() <= CHUNK_CHARS)
        );
    }

    #[test]
    fn a_document_is_capped_at_the_chunk_count() {
        let text = (0..MAX_CHUNKS * 4)
            .map(|index| format!("paragraph {index} {}", "x".repeat(CHUNK_CHARS)))
            .collect::<Vec<_>>()
            .join("\n\n");
        assert_eq!(chunk(&text).len(), MAX_CHUNKS);
    }
}
