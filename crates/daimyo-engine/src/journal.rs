//! The engine's view of a task's or session's journal (§8.7).
//!
//! The sidecar streams a journal to the org bucket while a durable task or a
//! session runs; the engine reads it back to relaunch a task whose instance
//! was lost and to fork a session. The manifest is the recovery point: its
//! last segment holds the events a crash interrupted, and its newest chain
//! is what a relaunched pod restores.

use std::sync::Arc;
use std::time::Duration;

use daimyo_archive::journal::{self, JournalLine, MANIFEST_KEY, Manifest};
use daimyo_launcher::JournalRestore;
use daimyo_store::orgs;
use daimyo_types::contract::{AgentEvent, InterruptedToolCall};
use serde_json::Value;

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

/// The tool call the journal leaves open, when one was in flight at the crash
/// (§8.7): the last `tool_call` of the newest segment with no `tool_result`
/// after it. `turn` restricts the search to one session turn's events.
pub(crate) async fn interrupted_call(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    manifest: &Manifest,
    turn: Option<u32>,
) -> Option<InterruptedToolCall> {
    let archive = deps.archive.as_ref()?;
    let last = manifest.segments.last()?;
    let bytes = journal::read_object(archive.stores(), bucket, &last.key)
        .await
        .ok()??;
    let mut open: Vec<InterruptedToolCall> = Vec::new();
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
            Ok(AgentEvent::ToolResult { id, .. }) => open.retain(|call| call.id != id),
            _ => {}
        }
    }
    open.pop()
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
