//! Recall: searching what was said in past conversations (§11c.3).
//!
//! Memory documents hold what was worth keeping about a person. They do not
//! hold everything that was said: a site the agent recommended in passing,
//! the wording of an answer three weeks ago. Recall is the other half. Every
//! finished turn of an agent that mounts a memory store is cut into chunks
//! with the turn's time and embedded, by the loop that indexes memory
//! documents, and [`search`] finds the chunks of the caller's own
//! conversations that match a question.
//!
//! Whose conversations a search reads is decided here and not by the caller.
//! The owner is the person the caller acts for. For a task or session the
//! agents are the ones that share a memory store with its agent: the same
//! circle a dream of that store reads, so an agent recalls what was said to
//! the agents it shares memory with and nothing said elsewhere. A person
//! asking for themselves reads every agent's.
#![allow(clippy::result_large_err)]

use chrono::{DateTime, Utc};
use daimyo_store::agents as agent_rows;
use daimyo_store::transcripts as rows;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::Serialize;
use serde_json::Value;
use tracing::warn;

use crate::deps::EngineDeps;
use crate::memory::caller_sub;
use crate::memory_index::{chunk, embed_texts};
use crate::memory_transcript::asked;

/// The reciprocal rank fusion constant, as memory search uses it.
const RRF_K: f64 = 60.0;

/// Most hits one search answers.
pub const MAX_HITS: i64 = 20;

/// A recall search.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallQuery {
    /// What to look for, as a question or as words.
    pub query: String,
    /// Most hits to answer, at most [`MAX_HITS`].
    pub limit: i64,
    /// Only what was said at or after this.
    pub since: Option<DateTime<Utc>>,
    /// Only what was said before this.
    pub until: Option<DateTime<Utc>>,
}

/// One passage of a past conversation that a search found.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallHit {
    /// When the turn it is from ended.
    pub at: DateTime<Utc>,
    /// The agent the conversation was with.
    pub agent: String,
    /// `session` or `task`.
    pub kind: String,
    /// The session id, or the task id of a task outside a session.
    pub conversation: String,
    /// The turn's task.
    pub task: String,
    /// The fused score: reciprocal rank fusion over both passes.
    pub score: f64,
    /// The passage: what the person said and what the agent answered.
    pub text: String,
}

/// Reads the finished turns the index owes, one round. Returns how many it
/// read.
///
/// A turn that fails is logged and left for the next round: the ledger has
/// no row for it, so nothing has to be remembered about it. A turn whose
/// embedding could not be had is indexed with empty vectors and found by
/// full text alone.
pub async fn index_pending(deps: &EngineDeps, limit: i64) -> u64 {
    let owed = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not open a transaction");
                return 0;
            }
        };
        match rows::list_unindexed(&mut tx, limit).await {
            Ok(owed) => owed,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not list turns");
                return 0;
            }
        }
    };
    let mut indexed = 0;
    for turn in &owed {
        let chunks = chunk(&turn_text(&turn.owner, &turn.input, turn.result.as_ref()));
        let vectors = embed_texts(deps, &chunks).await;
        let chunks: Vec<rows::TurnChunk> = chunks
            .into_iter()
            .enumerate()
            .map(|(index, content)| rows::TurnChunk {
                content,
                embedding: vectors.get(index).cloned().unwrap_or_default(),
            })
            .collect();
        let written = async {
            let mut tx = deps.store.engine_tx().await?;
            let recorded = rows::index_turn(&mut tx, turn, chunks).await?;
            tx.commit().await?;
            Ok::<bool, daimyo_store::StoreError>(recorded)
        }
        .await;
        match written {
            Ok(true) => indexed += 1,
            Ok(false) => {}
            Err(err) => {
                warn!(error = %err, task = %turn.task_id, "a turn was not indexed for recall; the next round retries");
            }
        }
    }
    indexed
}

/// One turn as the index holds it: what was asked, then what was answered.
/// A person's turn starts `user:`, a machine's `input (<who>):`, as the
/// conversation files of a dream do.
fn turn_text(owner: &str, input: &Value, result: Option<&Value>) -> String {
    let said = asked(input);
    let answered = match result {
        Some(result) => match result.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => result.to_string(),
        },
        None => String::new(),
    };
    let who = if owner.starts_with("user:") {
        "user".to_owned()
    } else {
        format!("input ({owner})")
    };
    if answered.trim().is_empty() {
        format!("{who}: {said}")
    } else {
        format!("{who}: {said}\n\nassistant: {answered}")
    }
}

/// Searches the caller's own past conversations (§11c.3).
///
/// Full text and embeddings, fused by reciprocal rank fusion, as memory
/// search is; with no embedding of the query the text pass answers alone.
/// The hits are whole chunks, best first.
///
/// # Errors
///
/// `invalid-input` for an empty query, a window that ends before it starts,
/// or a task whose agent mounts no memory store (it has no circle to recall
/// from); `unavailable` when the database cannot be read.
pub async fn search(
    deps: &EngineDeps,
    principal: &Principal,
    query: &RecallQuery,
) -> Result<Vec<RecallHit>, Problem> {
    let text = query.query.trim();
    if text.is_empty() {
        return Err(invalid("a recall search needs a query".to_owned()));
    }
    if let (Some(since), Some(until)) = (query.since, query.until)
        && until <= since
    {
        return Err(invalid(
            "the window of a recall search ends before it starts".to_owned(),
        ));
    }
    let org = principal.org().clone();
    let owner = caller_sub(principal).ok_or_else(|| {
        invalid("the caller acts for nobody whose conversations it could recall".to_owned())
    })?;
    let agents = circle(deps, principal).await?;
    let limit = query.limit.clamp(1, MAX_HITS);
    // Each pass returns twice the asked-for hits, so fusion has room to
    // reorder without losing a passage only one pass found.
    let per_pass = limit.saturating_mul(2).max(10);
    let scope = rows::Scope {
        org_id: org.as_str(),
        owner: &owner,
        agents: agents.as_deref(),
        since: query.since,
        until: query.until,
    };
    let embedding = embed_texts(deps, &[text.to_owned()])
        .await
        .into_iter()
        .next()
        .filter(|vector| !vector.is_empty());
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let lexical = rows::search_lexical(&mut tx, &scope, text, per_pass)
        .await
        .map_err(unavailable)?;
    let vector = match &embedding {
        Some(embedding) => rows::search_vector(&mut tx, &scope, embedding, per_pass)
            .await
            .map_err(unavailable)?,
        None => Vec::new(),
    };
    drop(tx);
    Ok(fuse(lexical, vector)
        .into_iter()
        .take(limit as usize)
        .collect())
}

/// The fewest characters a forget's `containing` may have: a word, not a
/// letter that half the index holds.
const MIN_FORGET_CHARS: usize = 3;

/// Takes passages of the caller's own conversations out of recall (§11c.3):
/// every passage of `conversation` (a session id, or a task id outside a
/// session), every passage whose text holds `containing`, or those that are
/// both. Returns how many passages went and how many finished turns the
/// index had not read yet and now never will; no forgotten turn is read in
/// again.
///
/// Only what recall holds goes: the conversation itself stays where it is
/// kept, and a dream whose window still covers it reads it again. A turn
/// still running when the forget is made is not covered.
///
/// # Errors
///
/// `policy-denied` for a task or session, which may search but not forget;
/// `invalid-input` when neither is named or `containing` is shorter than
/// three characters; `unavailable` when the database cannot be written.
pub async fn forget(
    deps: &EngineDeps,
    principal: &Principal,
    conversation: Option<&str>,
    containing: Option<&str>,
) -> Result<rows::Forgotten, Problem> {
    if matches!(principal, Principal::Workload { .. }) {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("a task or session searches recall but cannot forget from it"));
    }
    let conversation = conversation.map(str::trim).filter(|id| !id.is_empty());
    let containing = containing.map(str::trim).filter(|text| !text.is_empty());
    if conversation.is_none() && containing.is_none() {
        return Err(invalid(
            "a forget names a conversation, or text the passages to forget contain".to_owned(),
        ));
    }
    if let Some(text) = containing
        && text.chars().count() < MIN_FORGET_CHARS
    {
        return Err(invalid(format!(
            "containing must be at least {MIN_FORGET_CHARS} characters"
        )));
    }
    let org = principal.org().clone();
    let owner = principal.sub();
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let forgotten = rows::forget(&mut tx, org.as_str(), &owner, conversation, containing)
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    tracing::info!(
        org = %org,
        owner,
        passages = forgotten.passages,
        turns = forgotten.turns,
        "a forget took conversations out of recall"
    );
    Ok(forgotten)
}

/// The agents whose conversations the caller may recall: `None` for every
/// agent (a person or service asking for itself), else the agents of the
/// workload's project that mount a memory store its own agent mounts.
async fn circle(deps: &EngineDeps, principal: &Principal) -> Result<Option<Vec<String>>, Problem> {
    let Principal::Workload {
        org,
        project,
        agent,
        ..
    } = principal
    else {
        return Ok(None);
    };
    let agents = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        agent_rows::list(&mut tx, org.as_str())
            .await
            .map_err(unavailable)?
    };
    let own: Vec<String> = agents
        .iter()
        .find(|row| row.project == project.as_str() && row.name == agent.as_str())
        .map(|row| mounted_stores(&row.spec))
        .unwrap_or_default();
    if own.is_empty() {
        return Err(invalid(format!(
            "agent {agent} mounts no memory store, so it has no past conversations to recall"
        )));
    }
    Ok(Some(
        agents
            .iter()
            .filter(|row| row.project == project.as_str())
            .filter(|row| {
                mounted_stores(&row.spec)
                    .iter()
                    .any(|store| own.contains(store))
            })
            .map(|row| row.name.clone())
            .collect(),
    ))
}

/// The stores a mirrored `Agent` spec mounts.
fn mounted_stores(spec: &Value) -> Vec<String> {
    spec.get("memory")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|mount| mount.get("store").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Fuses the two passes by reciprocal rank: a passage both found outranks
/// one either found alone at the same ranks.
fn fuse(lexical: Vec<rows::Hit>, vector: Vec<rows::Hit>) -> Vec<RecallHit> {
    let mut fused: Vec<RecallHit> = Vec::new();
    for pass in [lexical, vector] {
        for (rank, hit) in pass.into_iter().enumerate() {
            let score = 1.0 / (RRF_K + rank as f64 + 1.0);
            match fused
                .iter_mut()
                .find(|known| known.task == hit.task_id && known.text == hit.content)
            {
                Some(known) => known.score += score,
                None => fused.push(RecallHit {
                    at: hit.at,
                    agent: hit.agent,
                    kind: hit.kind,
                    conversation: hit.conversation,
                    task: hit.task_id,
                    score,
                    text: hit.content,
                }),
            }
        }
    }
    fused.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(b.at.cmp(&a.at))
            .then(a.task.cmp(&b.task))
    });
    fused
}

fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hit(task: &str, chunk: i32, content: &str, at: &str) -> rows::Hit {
        rows::Hit {
            task_id: task.to_owned(),
            chunk,
            agent: "keeper".to_owned(),
            kind: "session".to_owned(),
            conversation: "s1".to_owned(),
            at: DateTime::parse_from_rfc3339(at)
                .expect("a time")
                .with_timezone(&Utc),
            score: 0.0,
            content: content.to_owned(),
        }
    }

    #[test]
    fn a_turn_is_indexed_as_what_was_asked_and_what_was_answered() {
        assert_eq!(
            turn_text(
                "user:ada",
                &json!({"prompt": "Any site for guided imagery?"}),
                Some(&json!({"text": "Try Mindful.org."})),
            ),
            "user: Any site for guided imagery?\n\nassistant: Try Mindful.org."
        );
        // A machine's turn names who asked; an answer that is not text is
        // kept as it is; a turn with no answer is the question alone.
        assert_eq!(
            turn_text("ci:marrow", &json!({"n": 1}), Some(&json!({"ok": true}))),
            "input (ci:marrow): {\"n\":1}\n\nassistant: {\"ok\":true}"
        );
        assert_eq!(
            turn_text("user:ada", &json!({"prompt": "Hello"}), None),
            "user: Hello"
        );
    }

    #[test]
    fn a_passage_both_passes_found_comes_first_and_ties_go_to_the_newer() {
        let lexical = vec![
            hit("t1", 0, "old words", "2026-11-01T10:00:00Z"),
            hit("t2", 0, "both passes", "2026-11-02T10:00:00Z"),
        ];
        let vector = vec![
            hit("t2", 0, "both passes", "2026-11-02T10:00:00Z"),
            hit("t3", 1, "newer meaning", "2026-11-03T10:00:00Z"),
        ];
        let fused = fuse(lexical, vector);
        let order: Vec<&str> = fused.iter().map(|hit| hit.task.as_str()).collect();
        // t2 is in both; t1 (rank 0 of one pass) outranks t3 (rank 1).
        assert_eq!(order, ["t2", "t1", "t3"]);
        assert!(fused[0].score > fused[1].score);
        // Two passages at the same rank of different passes: the newer first.
        let tied = fuse(
            vec![hit("a", 0, "x", "2026-11-01T10:00:00Z")],
            vec![hit("b", 0, "y", "2026-11-05T10:00:00Z")],
        );
        assert_eq!(tied[0].task, "b");
    }

    #[test]
    fn the_stores_an_agent_mounts_are_read_from_its_spec() {
        let spec =
            json!({"memory": [{"store": "personal", "scope": "perUser"}, {"store": "team"}]});
        assert_eq!(mounted_stores(&spec), ["personal", "team"]);
        assert!(mounted_stores(&json!({"memory": []})).is_empty());
        assert!(mounted_stores(&json!({})).is_empty());
    }
}
