//! The engine's view of a task's or session's journal (§8.7).
//!
//! The sidecar streams a journal to the org bucket while a durable task or a
//! session runs; the engine reads it back to relaunch a task whose instance
//! was lost and to fork a session. The manifest is the recovery point: its
//! segments hold the events a crash interrupted (the tool calls left open
//! among them are the replay guard's), and its newest chain is what a
//! relaunched pod restores.

use std::sync::Arc;
use std::time::Duration;

use daimyo_archive::journal::{self, JournalLine, MANIFEST_KEY, Manifest};
use daimyo_launcher::JournalRestore;
use daimyo_store::orgs;
use daimyo_types::contract::{AgentEvent, InterruptedToolCall};
use serde_json::Value;
use tracing::warn;

use crate::deps::EngineDeps;

/// How long a journal restore URL stays valid: the readiness wait is bounded
/// by 300 s, and the session workspace presigns use the same 10 minutes
/// (§11a.2).
pub(crate) const RESTORE_TTL: Duration = Duration::from_secs(10 * 60);

/// The org's bucket, when the mirrored org row names one (§11c.1).
pub(crate) async fn org_bucket(deps: &EngineDeps, org_id: &str) -> Result<Option<String>, String> {
    let mut tx = deps.store.engine_tx().await.map_err(|e| e.to_string())?;
    let bucket = orgs::get(&mut tx, org_id)
        .await
        .map_err(|e| e.to_string())?
        .and_then(|row| {
            row.spec
                .get("storage")
                .and_then(|storage| storage.get("bucket"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    Ok(bucket)
}

/// Reads a journal's manifest; `None` when the journal has none — or when S3
/// is unreachable, in which case a resume relaunches without a restore rather
/// than failing the task.
pub(crate) async fn read_manifest(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    prefix: &str,
) -> Option<Manifest> {
    let archive = deps.archive.as_ref()?;
    let bytes = journal::read_object(archive.stores(), bucket, &format!("{prefix}{MANIFEST_KEY}"))
        .await
        .ok()??;
    serde_json::from_slice(&bytes)
        .inspect_err(|error| tracing::warn!(%error, prefix, "the journal manifest did not parse"))
        .ok()
}

/// The tool calls the journal leaves open, when any were in flight at the
/// crash (§8.7): every `tool_call` of the kept segments with no `tool_result`
/// after it, in call order. A call a later `tool_result` answers is closed,
/// whichever segment holds it. `turn` restricts the search to one session
/// turn's events.
///
/// A segment that cannot be read is skipped with a warning: its calls are
/// then unknown to the replay guard, which is the same tolerance a journal
/// that cannot be read gets everywhere else in the relaunch.
pub(crate) async fn interrupted_calls(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    manifest: &Manifest,
    turn: Option<u32>,
) -> Vec<InterruptedToolCall> {
    let Some(archive) = deps.archive.as_ref() else {
        return Vec::new();
    };
    let mut open: Vec<InterruptedToolCall> = Vec::new();
    for segment in &manifest.segments {
        let bytes = match journal::read_object(archive.stores(), bucket, &segment.key).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                warn!(key = %segment.key, "a journal segment the manifest names is missing");
                continue;
            }
            Err(error) => {
                warn!(%error, key = %segment.key, "reading a journal segment failed");
                continue;
            }
        };
        for line in String::from_utf8_lossy(&bytes).lines() {
            let Ok(line) = serde_json::from_str::<JournalLine>(line) else {
                continue;
            };
            if turn.is_some() && line.turn != turn {
                continue;
            }
            match serde_json::from_value::<AgentEvent>(line.event) {
                Ok(AgentEvent::ToolCall {
                    id,
                    name,
                    args,
                    server,
                }) => open.push(InterruptedToolCall {
                    id,
                    name,
                    args,
                    server,
                    output: None,
                }),
                Ok(AgentEvent::ToolResult { id, .. }) => {
                    if let Some(index) = open.iter().rposition(|call| call.id == id) {
                        open.remove(index);
                    }
                }
                _ => {}
            }
        }
    }
    open
}

/// The presigned restore of a journal chain: a GET of the manifest and one of
/// every archive its newest chain names (§8.7).
pub(crate) async fn restore(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    prefix: &str,
    manifest: &Manifest,
) -> Option<JournalRestore> {
    let archive = deps.archive.as_ref()?;
    let chain = manifest.restore_chain()?;
    let stores = archive.stores();
    let manifest_url = journal::presign_get(
        stores,
        bucket,
        &format!("{prefix}{MANIFEST_KEY}"),
        RESTORE_TTL,
    )
    .await
    .ok()?;
    let mut objects = Vec::with_capacity(1 + chain.increments.len());
    for object in std::iter::once(&chain.base).chain(chain.increments.iter()) {
        objects.push(
            journal::presign_get(stores, bucket, &object.key, RESTORE_TTL)
                .await
                .ok()?,
        );
    }
    Some(JournalRestore {
        manifest: manifest_url,
        objects,
    })
}
