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

/// How many times a journal segment is read before the resume gives up (§8.7).
const SEGMENT_READ_ATTEMPTS: u32 = 3;

/// The pause between two reads of a journal segment (§8.7).
const SEGMENT_READ_BACKOFF: Duration = Duration::from_millis(250);

/// Runs `attempt` until it succeeds: at most `attempts` tries, pausing
/// `backoff` between them. The error of the last try is returned.
async fn retried<T, E, F, Fut>(attempts: u32, backoff: Duration, mut attempt: F) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut tries = 1;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) if tries >= attempts => return Err(error),
            Err(error) => {
                warn!(%error, tries, "a journal read failed; retrying");
                tokio::time::sleep(backoff).await;
                tries += 1;
            }
        }
    }
}

/// The failure message of a task or session turn whose journal could not be
/// read to guard its interrupted calls: it ends `lost`, not resumed (§8.7).
pub(crate) const UNRESUMABLE: &str =
    "the journal could not be read to guard interrupted calls; not resumed";

/// The tool calls the journal leaves open, when any were in flight at the
/// crash (§8.7): every `tool_call` of the kept segments with no `tool_result`
/// after it, in call order. A call a later `tool_result` answers is closed,
/// whichever segment holds it. `turn` restricts the search to one session
/// turn's events.
///
/// A segment that cannot be read, or is missing, fails the call: the calls it
/// holds are unknown to the replay guard, so the task must not run them again.
/// Each read is retried first (see [`retried`]) (§8.7).
pub(crate) async fn interrupted_calls(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    manifest: &Manifest,
    turn: Option<u32>,
) -> Result<Vec<InterruptedToolCall>, String> {
    let Some(archive) = deps.archive.as_ref() else {
        return Ok(Vec::new());
    };
    let mut open: Vec<InterruptedToolCall> = Vec::new();
    // Fetch only segments with outstanding calls, even when their intents
    // have fallen out of the bounded recent history. A legacy manifest has
    // no index and must still be scanned in order.
    let mut outstanding = std::collections::BTreeMap::new();
    let mut keys: Vec<&str> = Vec::new();
    if let Some(calls) = &manifest.open_calls {
        for call in calls.iter().filter(|c| turn.is_none() || c.turn == turn) {
            if keys.last().copied() != Some(call.key.as_str()) {
                keys.push(&call.key);
            }
            outstanding.insert(call.sequence, call);
        }
    } else {
        keys.extend(manifest.segments.iter().map(|s| s.key.as_str()));
    }
    for key in keys {
        let bytes = retried(SEGMENT_READ_ATTEMPTS, SEGMENT_READ_BACKOFF, || async {
            match journal::read_object(archive.stores(), bucket, key).await {
                Ok(Some(bytes)) => Ok(bytes),
                Ok(None) => Err("the segment is missing".to_owned()),
                Err(error) => Err(error.to_string()),
            }
        })
        .await
        .map_err(|reason| format!("journal segment {} could not be read: {reason}", key))?;
        // Decode one event at a time. A large tool result never requires
        // inflating the entire segment into memory.
        let input: Box<dyn std::io::Read + Send + '_> = if key.ends_with(".zst") {
            Box::new(zstd::stream::read::Decoder::new(bytes.as_ref()).map_err(|e| e.to_string())?)
        } else {
            Box::new(bytes.as_ref())
        };
        let lines = serde_json::Deserializer::from_reader(std::io::BufReader::new(input))
            .into_iter::<JournalLine>();
        for line in lines {
            let line = line.map_err(|e| format!("invalid journal segment {key}: {e}"))?;
            if manifest.open_calls.is_some() {
                let Some(call) = outstanding.remove(&line.sequence) else {
                    continue;
                };
                if call.key != key
                    || call.turn != line.turn
                    || line.event["id"] != call.id
                    || line.event["type"] != "tool_call"
                {
                    return Err(format!("invalid call position in {key}"));
                }
            }
            if turn.is_some() && line.turn != turn {
                continue;
            }
            match serde_json::from_value::<AgentEvent>(line.event) {
                Ok(AgentEvent::ToolCall {
                    id,
                    name,
                    args,
                    server,
                    ..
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
                Err(e) if manifest.open_calls.is_some() => return Err(e.to_string()),
                _ => {}
            }
        }
    }
    if !outstanding.is_empty() {
        return Err("journal missing indexed tool intent".into());
    }
    Ok(open)
}

/// Freeze the recovery point alongside the interrupted calls. Never select
/// a newer chain while retrying a launch with the original replay guard.
pub(crate) struct Restore {
    bucket: String,
    manifest: String,
    objects: Vec<String>,
}

impl Restore {
    pub(crate) fn select(bucket: &str, prefix: &str, manifest: &Manifest) -> Option<Self> {
        let chain = manifest.restore_chain()?;
        Some(Self {
            bucket: bucket.to_owned(),
            manifest: format!("{prefix}{MANIFEST_KEY}"),
            objects: std::iter::once(&chain.base)
                .chain(&chain.increments)
                .map(|object| object.key.clone())
                .collect(),
        })
    }

    pub(crate) async fn sign(
        &self,
        signer: &dyn crate::files::LaunchSigner,
    ) -> Result<JournalRestore, String> {
        let manifest = signer
            .get(&self.bucket, &self.manifest, RESTORE_TTL)
            .await?;
        let mut objects = Vec::with_capacity(self.objects.len());
        for key in &self.objects {
            objects.push(signer.get(&self.bucket, key, RESTORE_TTL).await?);
        }
        Ok(JournalRestore { manifest, objects })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[tokio::test]
    async fn a_read_that_fails_twice_is_retried_until_it_succeeds() {
        let calls = Cell::new(0_u32);
        let read = retried(3, Duration::from_millis(1), || async {
            calls.set(calls.get() + 1);
            if calls.get() < 3 {
                Err("unavailable".to_owned())
            } else {
                Ok(calls.get())
            }
        })
        .await;
        assert_eq!(read, Ok(3));
        assert_eq!(calls.get(), 3);
    }

    #[tokio::test]
    async fn a_read_that_keeps_failing_gives_up_after_its_last_try() {
        let calls = Cell::new(0_u32);
        let read: Result<(), String> = retried(3, Duration::from_millis(1), || async {
            calls.set(calls.get() + 1);
            Err(format!("try {}", calls.get()))
        })
        .await;
        assert_eq!(read, Err("try 3".to_owned()));
        assert_eq!(calls.get(), 3);
    }
}
