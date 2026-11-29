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

/// How many turns are embedded at once.
const EMBED_CONCURRENCY: usize = 8;

/// What one pass over the queue did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Pass {
    /// Turns taken from the queue, wanted by the index or not.
    taken: usize,
    /// Turns read into the index.
    indexed: u64,
    /// Of those, the turns whose embedding could not be had.
    degraded: u64,
}

/// One round of the recall indexer: reads the queue of finished turns,
/// batch after batch until it is empty or `budget` has passed, then gives
/// vectors to turns an earlier round had to index without them. Returns how
/// many turns it read and how many it gave vectors.
///
/// The budget is what keeps a long history filed at once (an import) from
/// holding the memory documents' turn at the lock for more than a round.
pub async fn round(deps: &EngineDeps, batch: i64, budget: std::time::Duration) -> (u64, u64) {
    let started = std::time::Instant::now();
    let mut indexed = 0;
    let embedder_up = loop {
        let pass = index_pass(deps, batch).await;
        indexed += pass.indexed;
        let embedder_up = pass.degraded == 0;
        // A short batch is the end of the queue. With the embedder down the
        // rest waits a round, so that as few turns as can be are left to heal.
        let full = i64::try_from(pass.taken).is_ok_and(|taken| taken >= batch);
        if !full || !embedder_up || started.elapsed() >= budget {
            break embedder_up;
        }
    };
    let healed = if embedder_up {
        embed_pending(deps, batch).await
    } else {
        0
    };
    (indexed, healed)
}

/// Queues the finished turns the index would want and the ledger lacks
/// (§11c.3), which an indexer does once when it starts: the trigger queues a
/// turn as it finishes, and this finds what it could not, the history of an
/// agent that came to mount a store later. Returns how many it queued.
pub async fn queue_backlog(deps: &EngineDeps) -> u64 {
    let queued = async {
        let mut tx = deps.store.engine_tx().await?;
        let queued = rows::queue_backlog(&mut tx).await?;
        tx.commit().await?;
        Ok::<u64, daimyo_store::StoreError>(queued)
    }
    .await;
    match queued {
        Ok(queued) => queued,
        Err(err) => {
            warn!(error = %err, "the recall indexer could not queue its backlog");
            0
        }
    }
}

/// Reads one batch of the queue. Returns how many turns it read into the
/// index.
///
/// A turn the index does not want (its agent mounts no store, its
/// conversation has no owner, or the ledger has it) only leaves the queue.
/// A turn that fails is logged and stays queued for the next round. A turn
/// whose embedding could not be had is indexed with empty vectors, found by
/// full text alone, and marked for [`embed_pending`].
pub async fn index_pending(deps: &EngineDeps, limit: i64) -> u64 {
    index_pass(deps, limit).await.indexed
}

/// One batch of [`index_pending`], with how many turns it took from the
/// queue and how many went in unembedded.
async fn index_pass(deps: &EngineDeps, limit: i64) -> Pass {
    let queued = async {
        let mut tx = deps.store.engine_tx().await?;
        let queued = rows::list_unindexed(&mut tx, limit).await?;
        let unwanted: Vec<String> = queued
            .iter()
            .filter(|turn| !turn.owed)
            .map(|turn| turn.task_id.clone())
            .collect();
        rows::dequeue(&mut tx, &unwanted).await?;
        tx.commit().await?;
        Ok::<Vec<rows::UnindexedTurn>, daimyo_store::StoreError>(queued)
    }
    .await;
    let queued = match queued {
        Ok(queued) => queued,
        Err(err) => {
            warn!(error = %err, "the recall indexer could not read its queue");
            return Pass::default();
        }
    };
    let mut pass = Pass {
        taken: queued.len(),
        ..Pass::default()
    };
    let owed: Vec<rows::UnindexedTurn> = queued.into_iter().filter(|turn| turn.owed).collect();
    // The embedder is the slow part, so the turns are embedded several at a
    // time and written one after another in the order they were queued.
    let mut embedded: Vec<Vec<rows::TurnChunk>> = Vec::with_capacity(owed.len());
    for group in owed.chunks(EMBED_CONCURRENCY) {
        let texts: Vec<Vec<String>> = group
            .iter()
            .map(|turn| chunk(&turn_text(&turn.owner, &turn.input, turn.result.as_ref())))
            .collect();
        let vectors =
            futures::future::join_all(texts.iter().map(|chunks| embed_texts(deps, chunks))).await;
        for (chunks, vectors) in texts.into_iter().zip(vectors) {
            embedded.push(
                chunks
                    .into_iter()
                    .enumerate()
                    .map(|(index, content)| rows::TurnChunk {
                        content,
                        embedding: vectors.get(index).cloned().unwrap_or_default(),
                    })
                    .collect(),
            );
        }
    }
    for (turn, chunks) in owed.iter().zip(embedded) {
        let degraded = chunks.iter().any(|chunk| chunk.embedding.is_empty());
        let written = async {
            let mut tx = deps.store.engine_tx().await?;
            let recorded = rows::index_turn(&mut tx, turn, chunks).await?;
            rows::dequeue(&mut tx, std::slice::from_ref(&turn.task_id)).await?;
            tx.commit().await?;
            Ok::<bool, daimyo_store::StoreError>(recorded)
        }
        .await;
        match written {
            Ok(true) => {
                pass.indexed += 1;
                pass.degraded += u64::from(degraded);
            }
            Ok(false) => {}
            Err(err) => {
                warn!(error = %err, task = %turn.task_id, "a turn was not indexed for recall; the next round retries");
            }
        }
    }
    pass
}

/// Gives vectors to turns that were indexed without them, oldest first, at
/// most `limit` turns. Returns how many turns it completed. It stops at the
/// first turn the embedder still cannot answer for, so a down embedder costs
/// one call a round.
pub async fn embed_pending(deps: &EngineDeps, limit: i64) -> u64 {
    let owed = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not open a transaction");
                return 0;
            }
        };
        match rows::list_unembedded(&mut tx, limit).await {
            Ok(owed) => owed,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not list unembedded turns");
                return 0;
            }
        }
    };
    let mut healed = 0;
    for turn in owed {
        let vectors = embed_texts(deps, &turn.chunks).await;
        if vectors.is_empty() {
            break;
        }
        let written = async {
            let mut tx = deps.store.engine_tx().await?;
            rows::set_embeddings(&mut tx, &turn, &vectors).await?;
            tx.commit().await?;
            Ok::<(), daimyo_store::StoreError>(())
        }
        .await;
        match written {
            Ok(()) => healed += 1,
            Err(err) => {
                warn!(error = %err, task = %turn.task_id, "a turn's vectors were not written; the next round retries");
            }
        }
    }
    healed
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

/// How many passages each pass hands the reranker when one is configured.
/// The reranker's time is in proportion to what it reads. On one person's
/// index, with 85 questions, reranking fifteen from each pass put the turn
/// that answered in the first eight for 91% and first for 71%; thirty from
/// each, 93% and 72%, and a search of the live server then took 6.2 seconds
/// at the median, most of it the reranker's on a GPU that also served chat;
/// the fused order of the passes, 84% and 55%.
const RERANK_PER_PASS: i64 = 15;

/// Searches the caller's own past conversations (§11c.3).
///
/// A full-text pass and an embedding pass, fused by reciprocal rank fusion;
/// with no embedding of the query the text pass answers alone. With
/// `[memory] rerankModel` the fused candidates are then ordered by a
/// cross-encoder at the gateway, which reads the question and each passage
/// together. The hits are whole chunks, best first.
///
/// # Errors
///
/// `invalid-input` for an empty query, a window that ends before it starts,
/// or a task whose agent mounts no memory store (it has no circle to recall
/// from); `policy-denied` for a task that may read none of the stores its
/// agent mounts; `unavailable` when the database cannot be read.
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
    let rerank_model = deps.cfg.memory_rerank_model.as_deref();
    // Without a reranker each pass returns twice the asked-for hits, so
    // fusion has room to reorder without losing a passage only one pass
    // found. A reranker reads more than that: it is what orders them.
    let per_pass = match rerank_model {
        Some(_) => RERANK_PER_PASS.max(limit),
        None => limit.saturating_mul(2).max(10),
    };
    let scope = rows::Scope {
        org_id: org.as_str(),
        owner: &owner,
        agents: agents.as_deref(),
        since: query.since,
        until: query.until,
    };
    // An embedding model trained with an instruction on the question's side
    // is given it; the passages were embedded bare.
    let asked = match &deps.cfg.memory_embedding_query_prefix {
        Some(prefix) => format!("{prefix}{text}"),
        None => text.to_owned(),
    };
    let embedding = embed_texts(deps, &[asked])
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
    let fused = fuse(lexical, vector);
    let ordered = match rerank_model {
        Some(model) => rerank(deps, model, text, fused).await,
        None => fused,
    };
    Ok(ordered.into_iter().take(limit as usize).collect())
}

/// Orders `hits` by how well each answers `query`, as the cross-encoder
/// `model` scores it at the gateway; a hit's score becomes that relevance.
/// A reranker that cannot be reached, or that does not score every passage,
/// leaves the fused order and its scores: recall still answers.
async fn rerank(
    deps: &EngineDeps,
    model: &str,
    query: &str,
    mut hits: Vec<RecallHit>,
) -> Vec<RecallHit> {
    if hits.len() < 2 {
        return hits;
    }
    let passages: Vec<String> = hits
        .iter_mut()
        .map(|hit| std::mem::take(&mut hit.text))
        .collect();
    let scored = deps.broker.rerank(model, query, &passages).await;
    for (hit, passage) in hits.iter_mut().zip(passages) {
        hit.text = passage;
    }
    match scored {
        Ok(scores) if scores.len() == hits.len() => {
            for (hit, score) in hits.iter_mut().zip(scores) {
                hit.score = score;
            }
            hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| b.at.cmp(&a.at)));
        }
        Ok(scores) => {
            warn!(
                model,
                passages = hits.len(),
                scores = scores.len(),
                "the reranker answered the wrong number of scores; recall keeps the fused order"
            );
        }
        Err(err) => {
            warn!(error = %err, model, "the reranker was not reached; recall keeps the fused order");
        }
    }
    hits
}

/// The fewest characters a forget's `containing` may have: a word, not a
/// letter that half the index holds.
const MIN_FORGET_CHARS: usize = 3;

/// Takes passages of the caller's own conversations out of recall (§11c.3):
/// every passage of `conversation` (a session id, or a task id outside a
/// session), every passage whose text holds `containing`, those that are
/// both, or with `everything` all of them. Returns how many passages went
/// and how many finished turns the index had not read yet and now never
/// will; no forgotten turn is read in again.
///
/// Only what recall holds goes: the conversation itself stays where it is
/// kept, and a dream whose window still covers it reads it again. A turn
/// still running when the forget is made is not covered.
///
/// # Errors
///
/// `policy-denied` for a task or session, which may search but not forget;
/// `invalid-input` when nothing is named, when `everything` comes with a
/// conversation or a text, or when `containing` is shorter than three
/// characters; `unavailable` when the database cannot be written.
pub async fn forget(
    deps: &EngineDeps,
    principal: &Principal,
    conversation: Option<&str>,
    containing: Option<&str>,
    everything: bool,
) -> Result<rows::Forgotten, Problem> {
    if matches!(principal, Principal::Workload { .. }) {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("a task or session searches recall but cannot forget from it"));
    }
    let conversation = conversation.map(str::trim).filter(|id| !id.is_empty());
    let containing = containing.map(str::trim).filter(|text| !text.is_empty());
    let named = conversation.is_some() || containing.is_some();
    if !named && !everything {
        return Err(invalid(
            "a forget names a conversation, text the passages to forget contain, or everything"
                .to_owned(),
        ));
    }
    if named && everything {
        return Err(invalid(
            "everything is asked for alone, without a conversation or a text".to_owned(),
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
    let forgotten = rows::forget(
        &mut tx,
        org.as_str(),
        &owner,
        conversation,
        containing,
        everything,
    )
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
/// workload's project that mount a memory store its own agent mounts and
/// policy lets the workload read.
///
/// Recall has no policy action of its own: what is said to the agents of a
/// store is what the store is made from, so whoever may read the person's
/// part of the store may search those conversations, and an org that denies
/// an agent the store denies it the conversations with the same rule.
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
    // What the workload holds decides its circle (SPEC-0004): the stores its
    // agent's spec lists and the ones attached to it.
    let own: Vec<String> = crate::memory::principal_mounts(deps, principal)
        .await?
        .into_iter()
        .map(|mount| mount.store)
        .collect();
    if own.is_empty() {
        return Err(invalid(format!(
            "agent {agent} mounts no memory store, so it has no past conversations to recall"
        )));
    }
    let mut readable: Vec<String> = Vec::new();
    for store in own {
        match crate::memory::authorize_read(deps, principal, &store, "").await {
            Ok(()) => readable.push(store),
            // A store policy keeps from the task, or one nobody has created
            // yet, adds nobody to the circle.
            Err(problem)
                if matches!(
                    problem.kind,
                    ProblemKind::PolicyDenied | ProblemKind::NotFound
                ) => {}
            Err(problem) => return Err(problem),
        }
    }
    if readable.is_empty() {
        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
            "agent {agent} may read none of the memory stores it mounts, so it may not search the conversations they are made from"
        )));
    }
    // The circle: the agents whose spec lists one of those stores, and the
    // agents with a workload that attached one.
    let mut circle: Vec<String> = agents
        .iter()
        .filter(|row| row.project == project.as_str())
        .filter(|row| {
            mounts(&row.spec)
                .iter()
                .any(|store| readable.contains(store))
        })
        .map(|row| row.name.clone())
        .collect();
    let attached = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        daimyo_store::memory::attached_agents(&mut tx, org.as_str(), project.as_str(), &readable)
            .await
            .map_err(unavailable)?
    };
    for agent in attached {
        if !circle.contains(&agent) {
            circle.push(agent);
        }
    }
    Ok(Some(circle))
}

/// The stores a mirrored `Agent` spec lists for every workload. A mount that
/// still says `perUser` named a directory per caller and lists nothing.
fn mounts(spec: &Value) -> Vec<String> {
    spec.get("memory")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|mount| {
            mount.get("scope").and_then(Value::as_str)
                != Some(daimyo_types::memory::LEGACY_PER_USER_SCOPE)
        })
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
    fn the_stores_an_agent_lists_are_read_from_its_spec() {
        // A mount that still says `perUser` named a directory per caller: it
        // lists no store of its own.
        let spec =
            json!({"memory": [{"store": "personal", "scope": "perUser"}, {"store": "team"}]});
        assert_eq!(mounts(&spec), ["team".to_owned()]);
        assert!(mounts(&json!({"memory": []})).is_empty());
        assert!(mounts(&json!({})).is_empty());
    }
}
