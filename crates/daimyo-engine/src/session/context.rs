//! Session machine context policies (D9): `isolated` starts a turn from an
//! empty conversation, `compact` from a bounded digest of the conversation
//! before it; the workspace stays either way.
//!
//! The engine enforces both through the agent contract (§11a.4): the turn
//! is delivered as `resumed` with the transcript cut at the turn, which an
//! agent seeds its conversation from instead of the one it holds. The
//! session keeps the cut (`context_floor`, `context_digest`), so a later
//! relaunch rebuilds from the cut, never from the whole transcript.

use daimyo_types::contract::{SessionHistoryEntry, SessionRole};
use serde_json::{Value, json};

/// The digest's size cap: a compacted conversation is at most this large.
pub const DIGEST_CAP_BYTES: usize = 32 * 1024;
/// How much of one input or result a digest keeps.
pub const ENTRY_CAP_CHARS: usize = 2_000;

/// The policy a turn carries, parsed from its `context_policy` column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// Summarize the conversation before the turn.
    Compact,
    /// Start the turn from an empty conversation.
    Isolated,
}

impl Policy {
    /// Parses a stored policy.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "compact" => Some(Self::Compact),
            "isolated" => Some(Self::Isolated),
            _ => None,
        }
    }

    /// The stored value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Isolated => "isolated",
        }
    }
}

fn clip(value: &Value) -> Value {
    let text = match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    if text.chars().count() <= ENTRY_CAP_CHARS {
        return value.clone();
    }
    let kept: String = text.chars().take(ENTRY_CAP_CHARS).collect();
    Value::String(format!("{kept}… [clipped]"))
}

/// The digest a `compact` turn starts from: one user entry, numbered just
/// before `turn`, holding the clipped turns the agent saw (newest kept when
/// over [`DIGEST_CAP_BYTES`]). A previous digest is carried as its oldest
/// entry, so repeated compaction stays bounded.
pub fn digest(seen: &[SessionHistoryEntry], turn: u32) -> SessionHistoryEntry {
    let mut turns: Vec<Value> = Vec::new();
    for entry in seen {
        if let Some(previous) = entry.input.as_ref().and_then(|i| i.get("compactedContext")) {
            turns.push(json!({"compacted": previous}));
            continue;
        }
        let side = match entry.role {
            SessionRole::User => {
                json!({"turn": entry.turn, "user": entry.input.as_ref().map(clip)})
            }
            SessionRole::Agent => {
                json!({"turn": entry.turn, "agent": entry.result.as_ref().map(clip)})
            }
        };
        turns.push(side);
    }
    let size = |turns: &[Value]| serde_json::to_vec(turns).map_or(0, |b| b.len());
    let mut dropped = 0usize;
    while size(&turns) > DIGEST_CAP_BYTES && !turns.is_empty() {
        turns.remove(0);
        dropped += 1;
    }
    SessionHistoryEntry {
        turn: turn.saturating_sub(1),
        role: SessionRole::User,
        input: Some(json!({"compactedContext": {
            "note": "The conversation before this point was compacted; these are its turns, clipped.",
            "droppedEntries": dropped,
            "turns": turns,
        }})),
        result: None,
        provenance: None,
    }
}

/// The transcript an agent rebuilds from: entries before `floor` are cut,
/// and the digest, when there is one, opens what remains.
pub fn cut(
    mut entries: Vec<SessionHistoryEntry>,
    floor: Option<u32>,
    digest: Option<SessionHistoryEntry>,
) -> Vec<SessionHistoryEntry> {
    let Some(floor) = floor else {
        return entries;
    };
    entries.retain(|e| e.turn >= floor);
    if let Some(digest) = digest {
        entries.insert(0, digest);
    }
    entries
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(turn: u32, input: Value) -> SessionHistoryEntry {
        SessionHistoryEntry {
            turn,
            role: SessionRole::User,
            input: Some(input),
            result: None,
            provenance: None,
        }
    }

    fn agent(turn: u32, result: Value) -> SessionHistoryEntry {
        SessionHistoryEntry {
            turn,
            role: SessionRole::Agent,
            input: None,
            result: Some(result),
            provenance: None,
        }
    }

    #[test]
    fn isolation_cuts_everything_before_the_floor() {
        let all = vec![
            user(1, json!("a")),
            agent(1, json!("b")),
            user(2, json!("c")),
        ];
        assert!(cut(all.clone(), Some(3), None).is_empty());
        assert_eq!(cut(all.clone(), Some(2), None).len(), 1);
        assert_eq!(
            cut(all, None, None).len(),
            3,
            "no floor keeps the transcript"
        );
    }

    #[test]
    fn compaction_is_bounded_clipped_and_carries_an_earlier_digest() {
        let big = "x".repeat(10 * ENTRY_CAP_CHARS);
        let seen: Vec<SessionHistoryEntry> = (1..=40)
            .flat_map(|t| [user(t, json!(big)), agent(t, json!({"ok": t}))])
            .collect();
        let d = digest(&seen, 41);
        assert_eq!(d.turn, 40);
        assert_eq!(
            d.role,
            SessionRole::User,
            "seeds the conversation, loads no agent state"
        );
        let bytes = serde_json::to_vec(&d).unwrap().len();
        assert!(bytes <= DIGEST_CAP_BYTES + 1024, "{bytes}");
        let ctx = &d.input.as_ref().unwrap()["compactedContext"];
        assert!(
            ctx["droppedEntries"].as_u64().unwrap() > 0,
            "oldest dropped first"
        );
        let last = ctx["turns"].as_array().unwrap().last().unwrap().clone();
        assert_eq!(
            last,
            json!({"turn": 40, "agent": {"ok": 40}}),
            "newest kept"
        );

        // A second compaction keeps the first digest as its oldest entry.
        let again = digest(&[d.clone(), user(41, json!("next"))], 42);
        let turns = again.input.unwrap()["compactedContext"]["turns"].clone();
        assert!(turns[0].get("compacted").is_some());
        let opened = cut(vec![user(41, json!("next"))], Some(41), Some(d));
        assert_eq!(opened.len(), 2);
        assert!(
            opened[0]
                .input
                .as_ref()
                .unwrap()
                .get("compactedContext")
                .is_some()
        );
    }
}
