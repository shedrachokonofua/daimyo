//! The task and session journal in the org bucket (§8.7).
//!
//! The sidecar writes a journal while a durable task or a session runs: every
//! agent event with its sequence number, and the workspace's changed files,
//! synced incrementally as they happen. The engine reads it to relaunch a
//! task whose instance was lost and to fork a session at a turn. Both sides
//! share the types here.
//!
//! A journal lives under its resource's prefix:
//!
//! - a task: `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/journal/`,
//!   beside its archive (§15.1);
//! - a session: `sessions/<project>/<agent>/<session_id>/journal/`, beside
//!   its workspace snapshots (§11a.2).
//!
//! The layout inside a prefix:
//!
//! - `manifest.json` — the recovery point: the event segments, the state
//!   chains, and the last committed sequence. Rewritten after every flush,
//!   after the objects it names are stored, so a crash between a data PUT
//!   and the manifest loses only the uncommitted flush.
//! - `events-<n>-<digest>.jsonl.zst` — one segment per flush; each line is
//!   `{"sequence", "turn"?, "event"}`.
//! - `state/base-<g>-<digest>.tar.zst` — a full workspace archive, generation `g`.
//! - `state/inc-<g>-<k>-<digest>.tar.zst` — the files changed since the previous
//!   archive of generation `g`; the paths deleted since it are recorded on
//!   the manifest entry, not in the archive.
//!
//! Object keys in the manifest are absolute (from the bucket root), so a
//! fork's manifest names the parent's immutable objects without copying
//! them; the parent's sidecar never overwrites a key it already wrote.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub use crate::archive::{presign_get_object as presign_get, read_object, write_object};
pub use crate::workspace::{
    EntryKind, TreeError, WorkspaceEntry, WorkspaceQuery, WorkspaceTree, query_workspace,
};

/// The manifest object's key inside a journal prefix.
pub const MANIFEST_KEY: &str = "manifest.json";

/// Manifest format version this code writes and reads.
pub const MANIFEST_VERSION: u32 = 1;

/// Increment archives after which the sidecar starts a fresh base (§8.7).
///
/// A restore replays one chain: its base and the increments on top. The cap
/// bounds the objects a resume or a fork downloads. The manifest keeps the
/// superseded chains so a fork at an earlier turn can still be assembled.
pub const COMPACT_AFTER: usize = 32;

/// State chains a manifest keeps; older ones are left to bucket retention.
pub const CHAINS_KEPT: usize = 8;

/// Recent segments retained for inspection and legacy recovery. Open call
/// positions remain addressable independently of this window.
pub const SEGMENTS_KEPT: usize = 64;

/// Reproducible build, cache, and test-artifact directory names excluded at
/// any depth from workspace snapshots and journal archives (G16).
///
/// Harness state under `.daimyo/` is preserved, while caches inside
/// `.daimyo/harness/home/` (such as `.cache`, `.bun`, `.cargo`) and the
/// harness `TMPDIR` (`.daimyo/harness/tmp`, via [`EXCLUDED_WORKSPACE_PATHS`])
/// are excluded.
pub const EXCLUDED_WORKSPACE_DIRS: &[&str] = &[
    "node_modules",
    "target",
    ".bun",
    ".cache",
    ".cargo",
    ".svelte-kit",
    "dist",
    "build",
    ".next",
    ".turbo",
    "__pycache__",
    ".venv",
    ".wrangler",
    "test-results",
    "playwright-report",
    ".tmp",
];

/// Workspace-relative directory prefixes excluded from workspace snapshots and
/// journal archives (G16).
///
/// Task pods run with a read-only root filesystem, so the harness places
/// `TMPDIR` inside `.daimyo/harness/tmp` and recreates it on every boot.
/// Excluding it by relative path keeps `TMPDIR` scratch files (e.g.
/// `nix-shell.*` / `miniflare-*`) out of archives without excluding a user
/// repository's own `tmp/` directory.
pub const EXCLUDED_WORKSPACE_PATHS: &[&str] = &[".daimyo/harness/tmp"];

/// Whether a directory named `name` is one of [`EXCLUDED_WORKSPACE_DIRS`].
pub fn is_excluded_workspace_dir(name: &std::ffi::OsStr) -> bool {
    name.to_str()
        .is_some_and(|name| EXCLUDED_WORKSPACE_DIRS.contains(&name))
}

/// Whether the directory at workspace-relative `relative` should be skipped
/// (either its basename is in [`EXCLUDED_WORKSPACE_DIRS`] or its relative path
/// matches [`EXCLUDED_WORKSPACE_PATHS`]).
pub fn is_excluded_workspace_path(relative: &std::path::Path) -> bool {
    let trimmed = relative.strip_prefix(".").unwrap_or(relative);
    if trimmed.file_name().is_some_and(is_excluded_workspace_dir) {
        return true;
    }
    EXCLUDED_WORKSPACE_PATHS
        .iter()
        .any(|prefix| trimmed.starts_with(prefix))
}

/// Whether `relative` lies beneath any directory in [`EXCLUDED_WORKSPACE_DIRS`]
/// or [`EXCLUDED_WORKSPACE_PATHS`].
///
/// For directory-name exclusions, only ancestor directory components are
/// checked, so a regular file whose own filename matches an excluded directory
/// name (e.g. a script named `build`) is still archived.
pub fn has_excluded_workspace_ancestor(relative: &std::path::Path) -> bool {
    let trimmed = relative.strip_prefix(".").unwrap_or(relative);
    if EXCLUDED_WORKSPACE_PATHS
        .iter()
        .any(|prefix| trimmed.starts_with(prefix))
    {
        return true;
    }
    trimmed
        .parent()
        .into_iter()
        .flat_map(std::path::Path::components)
        .any(|component| match component {
            std::path::Component::Normal(name) => is_excluded_workspace_dir(name),
            _ => false,
        })
}

/// The journal manifest: the recovery point of a task or session (§8.7).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    /// Manifest format version; [`MANIFEST_VERSION`].
    pub version: u32,
    /// The sequence of the last committed event; 0 when none was.
    pub last_sequence: u64,
    /// Event segments, oldest first; the last at most [`SEGMENTS_KEPT`].
    #[serde(default)]
    pub segments: Vec<Segment>,
    /// Outstanding calls by immutable segment and sequence. Missing on
    /// pre-index manifests. No tool arguments are copied into the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_calls: Option<Vec<CallPosition>>,
    /// State chains, oldest first; the last one is the current state.
    #[serde(default)]
    pub chains: Vec<Chain>,
    /// When the manifest was last written (RFC 3339).
    #[serde(default)]
    pub updated: String,
}

/// A committed recovery point, including state-only flushes with no new events.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalPosition {
    /// The last event sequence successfully committed by the manifest PUT.
    pub last_sequence: u64,
    /// The generation of the newest committed workspace base archive.
    pub generation: u64,
    /// The number of committed increments after that base archive.
    pub increments: u64,
    /// Content identity of the base; old snapshots without lineage prove nothing.
    #[serde(default)]
    pub base_sha256: String,
    /// Ordered fingerprints of base and increments, including deletion metadata.
    #[serde(default)]
    pub state_lineage: Vec<String>,
}

impl JournalPosition {
    /// Both the event and workspace recovery points must be covered.
    pub fn covers(&self, other: &Self) -> bool {
        !self.base_sha256.is_empty()
            && self.base_sha256 == other.base_sha256
            && !other.state_lineage.is_empty()
            && self.increments.checked_add(1) == Some(self.state_lineage.len() as u64)
            && other.increments.checked_add(1) == Some(other.state_lineage.len() as u64)
            && self
                .state_lineage
                .iter()
                .all(|fingerprint| !fingerprint.is_empty())
            && self.state_lineage.starts_with(&other.state_lineage)
            && self.last_sequence >= other.last_sequence
            && (self.generation, self.increments) >= (other.generation, other.increments)
    }
}

fn state_fingerprint(object: &StateObject) -> Option<String> {
    use sha2::Digest;
    struct HashWriter(sha2::Sha256);
    impl std::io::Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = HashWriter(sha2::Sha256::new());
    serde_json::to_writer(&mut writer, object).ok()?;
    Some(hex::encode(writer.0.finalize()))
}

/// One event segment of a journal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Segment {
    /// Object key of the JSONL segment.
    pub key: String,
    /// The first sequence in the segment.
    pub first_sequence: u64,
    /// The last sequence in the segment.
    pub last_sequence: u64,
    /// The session turn the segment was written in, when the pod serves
    /// turns; `None` for a one-shot task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u32>,
}

/// One state chain: a base archive and the increments on top of it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Chain {
    /// The base generation; its keys are `state/base-<g>-<digest>.tar.zst` and
    /// `state/inc-<g>-<k>-<digest>.tar.zst`.
    pub generation: u64,
    /// The full workspace archive the chain starts from.
    pub base: StateObject,
    /// The increments on top of the base, oldest first.
    #[serde(default)]
    pub increments: Vec<StateObject>,
}

/// One state archive in a chain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateObject {
    /// Object key in the org bucket.
    pub key: String,
    /// Archive size in bytes.
    pub bytes: u64,
    /// Lowercase hex SHA-256 of the archive bytes.
    pub sha256: String,
    /// The session turn the archive was written in, when the pod serves
    /// turns; `None` for a one-shot task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u32>,
    /// Workspace-relative paths deleted since the previous archive of the
    /// chain; a restore removes them after extracting this archive.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<String>,
}

/// One line of an event segment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalLine {
    /// The sequence the sidecar assigned the event.
    pub sequence: u64,
    /// The session turn the event belongs to, when the pod serves turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u32>,
    /// The event itself (§13.4 vocabulary).
    pub event: serde_json::Value,
}

/// A call can outlive the rolling window of recent segments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallPosition {
    /// Key of the segment containing the intent.
    pub key: String,
    /// Exact journal sequence within the segment.
    pub sequence: u64,
    /// Turn and tool id together correlate a result.
    pub turn: Option<u32>,
    /// Tool id.
    pub id: String,
}

impl Manifest {
    /// Advance with the segment in the same manifest PUT. Old journals stay
    /// on the scan path until a clean boundary, never infer an empty index.
    pub fn index_calls(&mut self, key: &str, lines: &[JournalLine]) {
        if self.segments.is_empty() && self.open_calls.is_none() {
            self.open_calls = Some(Vec::new());
        }
        let Some(calls) = self.open_calls.as_mut() else {
            return;
        };
        for line in lines {
            let Some(id) = line.event["id"].as_str() else {
                continue;
            };
            match line.event["type"].as_str() {
                Some("tool_call") => calls.push(CallPosition {
                    key: key.into(),
                    sequence: line.sequence,
                    turn: line.turn,
                    id: id.into(),
                }),
                Some("tool_result") => {
                    if let Some(i) = calls
                        .iter()
                        .rposition(|c| c.turn == line.turn && c.id == id)
                    {
                        calls.remove(i);
                    }
                }
                _ => {}
            }
        }
    }

    /// An empty manifest with no event segments and no workspace state chains.
    pub fn empty() -> Self {
        Self {
            version: MANIFEST_VERSION,
            last_sequence: 0,
            segments: Vec::new(),
            open_calls: None,
            chains: Vec::new(),
            updated: now_rfc3339(),
        }
    }

    /// The chain a restore replays: the newest one, when the journal has any.
    pub fn restore_chain(&self) -> Option<&Chain> {
        self.chains.last()
    }

    /// The position represented by this manifest once its PUT succeeds.
    pub fn committed_position(&self) -> Option<JournalPosition> {
        let chain = self.restore_chain()?;
        Some(JournalPosition {
            last_sequence: self.last_sequence,
            generation: chain.generation,
            increments: chain.increments.len() as u64,
            base_sha256: chain.base.sha256.clone(),
            state_lineage: std::iter::once(&chain.base)
                .chain(chain.increments.iter())
                .map(state_fingerprint)
                .collect::<Option<Vec<_>>>()?,
        })
    }

    /// The manifest of a session forked from this one at `turn` (§8.7).
    ///
    /// The fork continues the sequence numbering but starts its own segments;
    /// its state is the newest chain whose base was written at or before
    /// `turn`, with the increments after `turn` dropped. A journal whose
    /// chains all start after `turn` — a fork point older than
    /// [`CHAINS_KEPT`] compactions — restores from the oldest chain kept:
    /// the state is newer than the fork asked for, which is the documented
    /// bound of `:fork {atTurn}`.
    pub fn forked(&self, turn: u32) -> Manifest {
        let last_sequence = self
            .segments
            .iter()
            .filter(|segment| segment.turn.unwrap_or(0) <= turn)
            .map(|segment| segment.last_sequence)
            .max()
            .unwrap_or(0);
        let chain = self
            .chains
            .iter()
            .rev()
            .find(|chain| chain.base.turn.unwrap_or(0) <= turn)
            .or_else(|| self.chains.first())
            .map(|chain| Chain {
                generation: chain.generation,
                base: chain.base.clone(),
                increments: chain
                    .increments
                    .iter()
                    .filter(|inc| inc.turn.unwrap_or(0) <= turn)
                    .cloned()
                    .collect(),
            });
        Manifest {
            version: MANIFEST_VERSION,
            last_sequence,
            open_calls: None,
            segments: Vec::new(),
            chains: chain.into_iter().collect(),
            updated: now_rfc3339(),
        }
    }

    /// A controller cut cannot use the ordinary fork's approximate fallback
    /// after compaction. Untagged state has no provable position either.
    pub fn checkpoint_cut(&self, turn: u32) -> Option<Manifest> {
        let cut = self.forked(turn);
        let chain = cut.restore_chain()?;
        (chain.base.turn? <= turn && chain.increments.iter().all(|inc| inc.turn.is_some()))
            .then_some(cut)
    }

    /// Whether any state archive of the journal carries a turn tag (§8.7).
    ///
    /// A journal without tags never recorded where a turn's state begins, so
    /// a fork below its latest turn has no cut to make: the state it would
    /// restore is the parent's latest.
    pub fn has_turn_tags(&self) -> bool {
        self.chains.iter().any(|chain| {
            chain.base.turn.is_some() || chain.increments.iter().any(|inc| inc.turn.is_some())
        })
    }
}

/// The journal prefix of one task (§8.7), beside its archive prefix (§15.1).
pub fn task_prefix(project: &str, agent: &str, task_id: &str, created_at: DateTime<Utc>) -> String {
    format!(
        "tasks/{project}/{agent}/{yyyy}/{task_id}/journal/",
        yyyy = created_at.format("%Y/%m"),
    )
}

/// The journal prefix of one session (§8.7), beside its workspace snapshots.
pub fn session_prefix(project: &str, agent: &str, session_id: &str) -> String {
    format!("sessions/{project}/{agent}/{session_id}/journal/")
}

/// The current time as an RFC 3339 string.
pub fn now_rfc3339() -> String {
    Utc::now().to_rfc3339()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn state(key: &str, turn: Option<u32>) -> StateObject {
        StateObject {
            key: key.to_owned(),
            bytes: 1,
            sha256: "00".to_owned(),
            turn,
            deleted: Vec::new(),
        }
    }

    fn manifest() -> Manifest {
        Manifest {
            version: MANIFEST_VERSION,
            last_sequence: 5,
            open_calls: None,
            segments: vec![
                Segment {
                    key: "p/events-000001.jsonl".into(),
                    first_sequence: 1,
                    last_sequence: 3,
                    turn: Some(1),
                },
                Segment {
                    key: "p/events-000002.jsonl".into(),
                    first_sequence: 4,
                    last_sequence: 5,
                    turn: Some(2),
                },
            ],
            chains: vec![
                Chain {
                    generation: 1,
                    base: state("p/state/base-1.tar.zst", Some(1)),
                    increments: vec![state("p/state/inc-1-1.tar.zst", Some(2))],
                },
                Chain {
                    generation: 2,
                    base: state("p/state/base-2.tar.zst", Some(3)),
                    increments: vec![state("p/state/inc-2-1.tar.zst", Some(4))],
                },
            ],
            updated: now_rfc3339(),
        }
    }

    #[test]
    fn a_restore_replays_the_newest_chain() {
        let manifest = manifest();
        let chain = manifest.restore_chain().expect("a chain");
        assert_eq!(chain.generation, 2);
        assert_eq!(chain.increments.len(), 1);
    }

    #[test]
    fn a_fork_takes_the_chain_of_its_turn() {
        let forked = manifest().forked(2);
        // The newest base written at or before turn 2 is generation 1, and
        // only its turn-2 increment survives; turn 3's base is too new.
        let chain = forked.restore_chain().expect("a chain");
        assert_eq!(chain.generation, 1);
        assert_eq!(chain.increments.len(), 1);
        assert_eq!(
            forked.last_sequence, 5,
            "both segments are at or before turn 2"
        );
        assert!(forked.segments.is_empty(), "a fork starts its own segments");
    }

    #[test]
    fn a_fork_past_a_compaction_falls_back_to_the_oldest_chain() {
        let forked = manifest().forked(0);
        let chain = forked.restore_chain().expect("a chain");
        assert_eq!(chain.generation, 1);
        assert!(
            chain.increments.is_empty(),
            "no increment is at or before turn 0"
        );
        assert_eq!(forked.last_sequence, 0);
    }

    #[test]
    fn execution_cut_never_uses_a_future_base() {
        assert!(manifest().checkpoint_cut(0).is_none());
        assert!(manifest().checkpoint_cut(2).is_some());
    }

    #[test]
    fn only_a_journal_with_a_tagged_state_has_turn_boundaries() {
        assert!(manifest().has_turn_tags());
        let mut untagged = manifest();
        for chain in &mut untagged.chains {
            chain.base.turn = None;
            for increment in &mut chain.increments {
                increment.turn = None;
            }
        }
        assert!(!untagged.has_turn_tags());
        let no_chain = Manifest {
            chains: Vec::new(),
            ..untagged
        };
        assert!(!no_chain.has_turn_tags(), "no state at all has no boundary");
    }

    #[test]
    fn empty_manifest_has_current_version_and_no_state() {
        let empty = Manifest::empty();
        assert_eq!(empty.version, MANIFEST_VERSION);
        assert_eq!(empty.last_sequence, 0);
        assert!(empty.segments.is_empty());
        assert!(empty.chains.is_empty());
        assert!(empty.open_calls.is_none());
        assert!(!empty.has_turn_tags());
    }

    #[test]
    fn a_journal_line_keeps_the_vocabulary_event() {
        let line = JournalLine {
            sequence: 7,
            turn: None,
            event: json!({"type": "tool_call", "id": "t1", "name": "shell", "args": {}}),
        };
        let json = serde_json::to_value(&line).unwrap();
        assert_eq!(json["sequence"], 7);
        assert!(json.get("turn").is_none());
        assert_eq!(json["event"]["type"], "tool_call");
        let back: JournalLine = serde_json::from_value(json).unwrap();
        assert_eq!(back, line);
    }

    #[test]
    fn the_prefixes_match_the_archive_layout() {
        let created: DateTime<Utc> = "2026-10-06T21:15:00Z".parse().unwrap();
        assert_eq!(
            task_prefix("marrow", "marrow", "01J9Z8", created),
            "tasks/marrow/marrow/2026/10/01J9Z8/journal/"
        );
        assert_eq!(
            session_prefix("marrow", "marrow", "01J9Z9"),
            "sessions/marrow/marrow/01J9Z9/journal/"
        );
    }

    #[test]
    fn excluded_workspace_dirs_match_expected_build_and_cache_dirs() {
        use std::ffi::OsStr;
        use std::path::Path;

        for dir in [
            "node_modules",
            "target",
            ".bun",
            ".cache",
            ".cargo",
            ".svelte-kit",
            "dist",
            "build",
            ".next",
            ".turbo",
            "__pycache__",
            ".venv",
            ".wrangler",
            "test-results",
            "playwright-report",
            ".tmp",
        ] {
            assert!(is_excluded_workspace_dir(OsStr::new(dir)), "{dir}");
            assert!(is_excluded_workspace_path(Path::new(dir)), "path {dir}");
            assert!(
                has_excluded_workspace_ancestor(Path::new(&format!("{dir}/file.txt"))),
                "{dir}/file.txt"
            );
            assert!(
                has_excluded_workspace_ancestor(Path::new(&format!("pkg/sub/{dir}/deep/file.txt"))),
                "pkg/sub/{dir}/deep/file.txt"
            );
            // A regular file whose own name matches an excluded dir is not excluded by ancestor check.
            assert!(
                !has_excluded_workspace_ancestor(Path::new(dir)),
                "file named {dir}"
            );
            assert!(
                !has_excluded_workspace_ancestor(Path::new(&format!("scripts/{dir}"))),
                "scripts/{dir}"
            );
        }
        // Harness TMPDIR is excluded by relative path, without excluding user `tmp/` dirs.
        assert!(is_excluded_workspace_path(Path::new(".daimyo/harness/tmp")));
        assert!(is_excluded_workspace_path(Path::new(
            "./.daimyo/harness/tmp"
        )));
        assert!(has_excluded_workspace_ancestor(Path::new(
            ".daimyo/harness/tmp/nix-shell.abc/miniflare/db.sqlite"
        )));
        for kept in [
            ".daimyo",
            ".daimyo/harness/sessions.json",
            "tmp/fixture.json",
            "src/tmp/helper.ts",
            "src/main.rs",
            "web/src/routes/+page.svelte",
        ] {
            assert!(!is_excluded_workspace_dir(OsStr::new(kept)), "{kept}");
            assert!(!is_excluded_workspace_path(Path::new(kept)), "{kept}");
            assert!(!has_excluded_workspace_ancestor(Path::new(kept)), "{kept}");
        }
    }
}

#[cfg(test)]
mod position_tests {
    use super::*;

    fn manifest() -> Manifest {
        serde_json::from_value(serde_json::json!({
            "version": 1, "lastSequence": 12,
            "chains": [{"generation": 1,
                "base": {"key": "state/base-1.tar.zst", "bytes": 1, "sha256": "base-sha"},
                "increments": [{"key": "state/inc-1-1.tar.zst", "bytes": 1,
                    "sha256": "inc-sha", "deleted": ["old.txt"]}]
            }]
        }))
        .unwrap()
    }

    #[test]
    fn newer_numeric_position_cannot_cover_different_base_or_divergent_increment() {
        let current = manifest().committed_position().unwrap();
        let mut reset = manifest();
        reset.last_sequence = 99;
        reset.chains[0].increments[0].sha256 = "divergent-inc".to_owned();
        assert!(!reset.committed_position().unwrap().covers(&current));
        reset.chains[0].base.sha256 = "other-base".to_owned();
        assert!(!reset.committed_position().unwrap().covers(&current));
    }

    #[test]
    fn deletion_metadata_is_part_of_state_ancestry() {
        let current = manifest().committed_position().unwrap();
        let mut different_deletions = manifest();
        different_deletions.chains[0].increments[0].deleted = vec!["different.txt".to_owned()];
        assert!(
            !different_deletions
                .committed_position()
                .unwrap()
                .covers(&current)
        );
    }

    #[test]
    fn same_ancestry_newer_increment_covers_prior_recovery_point() {
        let current = manifest().committed_position().unwrap();
        let mut newer = manifest();
        let mut increment = newer.chains[0].increments[0].clone();
        increment.key = "state/inc-1-2.tar.zst".to_owned();
        increment.sha256 = "new-inc-sha".to_owned();
        newer.chains[0].increments.push(increment);
        let newer = newer.committed_position().unwrap();
        assert!(newer.covers(&current));
        assert!(!current.covers(&newer));
        let legacy: JournalPosition = serde_json::from_value(serde_json::json!({
            "lastSequence": 99, "generation": 99, "increments": 99
        }))
        .unwrap();
        assert!(!legacy.covers(&current));
    }
}

#[test]
fn an_open_call_survives_segment_eviction_and_reused_ids_in_other_turns() {
    let mut manifest = Manifest::default();
    let line = |sequence, turn, kind| JournalLine {
        sequence,
        turn: Some(turn),
        event: serde_json::json!({"type":kind,"id":"same"}),
    };
    manifest.index_calls("first", &[line(1, 1, "tool_call")]);
    for seq in 2..=100 {
        manifest.index_calls("later", &[line(seq, 2, "tool_result")]);
    }
    let bytes = serde_json::to_vec(&manifest).unwrap();
    let mut restored: Manifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored.open_calls.as_ref().unwrap()[0].key, "first");
    restored.index_calls("last", &[line(101, 1, "tool_result")]);
    assert!(restored.open_calls.unwrap().is_empty());
}
