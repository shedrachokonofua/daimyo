//! Queries over the recall index (§11c.3).
//!
//! `transcript_chunks` holds what was said in the finished turns of agents
//! that mount a memory store, cut into chunks with the turn's time, so the
//! person who had a conversation can search it later. `transcript_queue` is
//! what the indexer has yet to look at: a trigger enters a task when it
//! succeeds (migration 0065). `transcript_turns` is the ledger of turns the
//! index has read, so a turn is read once.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// A finished turn in the indexer's queue.
#[derive(Clone, Debug, PartialEq)]
pub struct UnindexedTurn {
    /// The turn's task.
    pub task_id: String,
    /// The org it ran in.
    pub org_id: String,
    /// Its project.
    pub project: String,
    /// The agent that answered.
    pub agent: String,
    /// The session it is a turn of; `None` for a task outside a session.
    pub session_id: Option<String>,
    /// The principal the conversation belongs to: the session's owner, or
    /// whoever started the task. Empty when it has none.
    pub owner: String,
    /// What was asked.
    pub input: Value,
    /// What was answered.
    pub result: Option<Value>,
    /// When the turn ended.
    pub ended_at: DateTime<Utc>,
    /// Whether the index wants it: its workload holds a memory store, one
    /// its agent's spec lists or one attached to it (SPEC-0004; a workload
    /// that keeps no memory has no recall either), its
    /// conversation has an owner, and the ledger has no row for it. A turn
    /// the index does not want only leaves the queue.
    pub owed: bool,
}

/// The next finished turns of the queue, across every org, oldest queued
/// first, each with whether the index wants it.
pub async fn list_unindexed(conn: &mut PgConnection, limit: i64) -> Result<Vec<UnindexedTurn>> {
    let rows = sqlx::query!(
        r#"
        SELECT t.id, t.org_id, t.project, t.agent, t.session_id, t.input, t.result,
               t.ended_at AS "ended_at!",
               COALESCE(s.owner, t.trigger->>'by', '') AS "owner!",
               (COALESCE(s.owner, t.trigger->>'by') IS NOT NULL
                AND (CASE WHEN jsonb_typeof(a.spec->'memory') = 'array'
                          THEN jsonb_array_length(a.spec->'memory') > 0
                          ELSE false END
                     OR EXISTS (
                       SELECT 1 FROM memory_attachments m
                       WHERE m.org_id = t.org_id
                         AND ((m.workload_kind = 'session' AND m.workload_id = t.session_id)
                           OR (m.workload_kind = 'task' AND m.workload_id = t.id))))
                AND NOT EXISTS (SELECT 1 FROM transcript_turns x WHERE x.task_id = t.id)
               ) AS "owed!"
        FROM transcript_queue q
        JOIN tasks t ON t.id = q.task_id
        LEFT JOIN agents a ON a.org_id = t.org_id AND a.name = t.agent
        LEFT JOIN sessions s ON s.id = t.session_id
        WHERE t.ended_at IS NOT NULL AND t.state = 'succeeded'
        ORDER BY q.queued_at, q.task_id
        LIMIT $1
        "#,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| UnindexedTurn {
            task_id: row.id,
            org_id: row.org_id,
            project: row.project,
            agent: row.agent,
            session_id: row.session_id,
            owner: row.owner,
            input: row.input,
            result: row.result,
            ended_at: row.ended_at,
            owed: row.owed,
        })
        .collect())
}

/// Takes turns out of the queue: read into the index, or not wanted by it.
pub async fn dequeue(conn: &mut PgConnection, task_ids: &[String]) -> Result<()> {
    if task_ids.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        "DELETE FROM transcript_queue WHERE task_id = ANY($1)",
        task_ids,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Queues every finished turn the index would want and the ledger lacks,
/// whether or not the trigger queued it. Returns how many were added.
///
/// This is the whole anti-join the queue exists to spare each round, so it
/// is run once when an indexer starts: it is what reads in the history of
/// an agent that came to mount a store after its turns had left the queue.
pub async fn queue_backlog(conn: &mut PgConnection) -> Result<u64> {
    let queued = sqlx::query!(
        r#"
        INSERT INTO transcript_queue (task_id, org_id)
        SELECT t.id, t.org_id
        FROM tasks t
        LEFT JOIN agents a ON a.org_id = t.org_id AND a.name = t.agent
        WHERE t.ended_at IS NOT NULL AND t.state = 'succeeded'
          AND (CASE WHEN jsonb_typeof(a.spec->'memory') = 'array'
                    THEN jsonb_array_length(a.spec->'memory') > 0
                    ELSE false END
               OR EXISTS (
                 SELECT 1 FROM memory_attachments m
                 WHERE m.org_id = t.org_id
                   AND ((m.workload_kind = 'session' AND m.workload_id = t.session_id)
                     OR (m.workload_kind = 'task' AND m.workload_id = t.id))))
          AND NOT EXISTS (SELECT 1 FROM transcript_turns x WHERE x.task_id = t.id)
        ON CONFLICT (task_id) DO NOTHING
        "#,
    )
    .execute(conn)
    .await?;
    Ok(queued.rows_affected())
}

/// One chunk of a turn to index.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnChunk {
    /// The chunk's text.
    pub content: String,
    /// Its embedding; empty when the embedder was unavailable, which leaves
    /// the chunk searchable by full text alone.
    pub embedding: Vec<f32>,
}

/// Records one turn as read, with its chunks. A turn already in the ledger
/// is left as it is, so two indexers that race on one turn write it once.
/// Returns whether this call recorded it.
///
/// A turn with a chunk that has no vector is recorded as not `embedded`, for
/// [`list_unembedded`] to find.
pub async fn index_turn(
    conn: &mut PgConnection,
    turn: &UnindexedTurn,
    chunks: Vec<TurnChunk>,
) -> Result<bool> {
    let embedded = chunks.iter().all(|chunk| !chunk.embedding.is_empty());
    let recorded = sqlx::query!(
        r#"
        INSERT INTO transcript_turns (org_id, task_id, chunks, embedded)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (task_id) DO NOTHING
        "#,
        turn.org_id,
        turn.task_id,
        chunks.len() as i32,
        embedded,
    )
    .execute(&mut *conn)
    .await?;
    if recorded.rows_affected() == 0 {
        return Ok(false);
    }
    let (kind, conversation) = match &turn.session_id {
        Some(session) => ("session", session.as_str()),
        None => ("task", turn.task_id.as_str()),
    };
    for (index, chunk) in chunks.into_iter().enumerate() {
        sqlx::query!(
            r#"
            INSERT INTO transcript_chunks
                (org_id, project, agent, owner, kind, conversation, task_id, at, chunk,
                 content, embedding)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                    NULLIF($11::real[], '{}'::real[])::vector)
            "#,
            turn.org_id,
            turn.project,
            turn.agent,
            turn.owner,
            kind,
            conversation,
            turn.task_id,
            turn.ended_at,
            index as i32,
            chunk.content,
            &chunk.embedding,
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(true)
}

/// A turn that was indexed without vectors, with its chunks' texts in order.
#[derive(Clone, Debug, PartialEq)]
pub struct UnembeddedTurn {
    /// The turn's task.
    pub task_id: String,
    /// The text of each chunk the index still holds, by chunk number.
    pub chunks: Vec<String>,
    /// The chunk numbers, beside `chunks`.
    pub numbers: Vec<i32>,
}

/// The turns indexed without vectors that still have chunks, across every
/// org, oldest first, at most `limit` turns.
pub async fn list_unembedded(conn: &mut PgConnection, limit: i64) -> Result<Vec<UnembeddedTurn>> {
    let rows = sqlx::query!(
        r#"
        SELECT c.task_id, c.chunk, c.content
        FROM transcript_chunks c
        WHERE c.task_id IN (
            SELECT t.task_id FROM transcript_turns t
            WHERE NOT t.embedded
              AND EXISTS (SELECT 1 FROM transcript_chunks x WHERE x.task_id = t.task_id)
            ORDER BY t.indexed_at
            LIMIT $1)
        ORDER BY c.task_id, c.chunk
        "#,
        limit,
    )
    .fetch_all(conn)
    .await?;
    let mut turns: Vec<UnembeddedTurn> = Vec::new();
    for row in rows {
        match turns.last_mut() {
            Some(turn) if turn.task_id == row.task_id => {
                turn.chunks.push(row.content);
                turn.numbers.push(row.chunk);
            }
            _ => turns.push(UnembeddedTurn {
                task_id: row.task_id,
                chunks: vec![row.content],
                numbers: vec![row.chunk],
            }),
        }
    }
    Ok(turns)
}

/// Gives a turn's chunks their vectors, one per chunk of `turn` in order,
/// and marks the turn embedded.
pub async fn set_embeddings(
    conn: &mut PgConnection,
    turn: &UnembeddedTurn,
    vectors: &[Vec<f32>],
) -> Result<()> {
    for (number, vector) in turn.numbers.iter().zip(vectors) {
        sqlx::query!(
            "UPDATE transcript_chunks SET embedding = NULLIF($3::real[], '{}'::real[])::vector WHERE task_id = $1 AND chunk = $2",
            turn.task_id,
            number,
            vector,
        )
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query!(
        "UPDATE transcript_turns SET embedded = true WHERE task_id = $1",
        turn.task_id,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Whose conversations a search reads, and from when.
#[derive(Clone, Debug, PartialEq)]
pub struct Scope<'a> {
    /// The org.
    pub org_id: &'a str,
    /// The principal the conversations belong to.
    pub owner: &'a str,
    /// The agents whose conversations are read; `None` reads every agent's.
    pub agents: Option<&'a [String]>,
    /// Only turns that ended at or after this.
    pub since: Option<DateTime<Utc>>,
    /// Only turns that ended before this.
    pub until: Option<DateTime<Utc>>,
}

/// One chunk a search found.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    /// The turn's task.
    pub task_id: String,
    /// The chunk's index inside the turn.
    pub chunk: i32,
    /// The agent the conversation was with.
    pub agent: String,
    /// `session` or `task`.
    pub kind: String,
    /// The session id, or the task id of a task outside a session.
    pub conversation: String,
    /// When the turn ended.
    pub at: DateTime<Utc>,
    /// The pass's score: a full-text rank or a cosine similarity.
    pub score: f64,
    /// The chunk's text.
    pub content: String,
}

/// The full-text pass of a recall search.
///
/// A question is not a list of required words, so a chunk matches when it
/// holds any of the query's words (stemmed, stop words dropped). A match is
/// worth more the rarer its word is among the chunks the search may read: a
/// chunk's score is the sum, over the query's words it holds, of the word's
/// inverse document frequency (the BM25 form), and equal scores go to the
/// chunk that holds the words more often and closer together, then to the
/// newer. A query with no word left matches nothing.
///
/// Rarity is what carries a question: on one person's index of 4,774 chunks,
/// ranking by frequency and closeness alone (`ts_rank_cd`) put the turn that
/// answered a question in the first eight for 36% of 85 questions, because
/// a few common words outvoted the one rare word that named the thing; this
/// ranking, 72%.
///
/// Every step of the query is `MATERIALIZED`, which fixes its plan: each is
/// worked out once, in the order written. Left to the planner, the steps
/// that are read once are folded into their reader, and the plan it keeps
/// for a prepared statement after five uses counted the scope again for
/// every matched chunk: 8.7 seconds where the first five took 0.12, on
/// every connection of the pool in turn (2026-11-24).
pub async fn search_lexical(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    query: &str,
    limit: i64,
) -> Result<Vec<Hit>> {
    let rows = sqlx::query!(
        r#"
        WITH terms AS MATERIALIZED (
            SELECT lexeme AS term FROM unnest(to_tsvector('english', $6))
        ),
        scope AS MATERIALIZED (
            SELECT c.task_id, c.chunk, c.agent, c.kind, c.conversation, c.at, c.tsv, c.content
            FROM transcript_chunks c
            WHERE c.org_id = $1 AND c.owner = $2
              AND ($3::text[] IS NULL OR c.agent = ANY($3))
              AND ($4::timestamptz IS NULL OR c.at >= $4)
              AND ($5::timestamptz IS NULL OR c.at < $5)
        ),
        total AS MATERIALIZED (SELECT count(*)::float8 AS n FROM scope),
        matched AS MATERIALIZED (
            SELECT s.task_id, s.chunk, t.term
            FROM terms t
            JOIN scope s ON s.tsv @@ quote_literal(t.term)::tsquery
        ),
        weight AS MATERIALIZED (
            SELECT m.term,
                   ln(1 + (total.n - count(*)::float8 + 0.5) / (count(*)::float8 + 0.5)) AS idf
            FROM matched m, total
            GROUP BY m.term, total.n
        ),
        scored AS MATERIALIZED (
            SELECT m.task_id, m.chunk, sum(w.idf)::float8 AS score
            FROM matched m
            JOIN weight w USING (term)
            GROUP BY m.task_id, m.chunk
        ),
        every AS MATERIALIZED (
            SELECT string_agg(quote_literal(term), ' | ')::tsquery AS query FROM terms
        )
        SELECT s.task_id AS "task_id!", s.chunk AS "chunk!", s.agent AS "agent!",
               s.kind AS "kind!", s.conversation AS "conversation!", s.at AS "at!",
               x.score AS "score!", s.content AS "content!"
        FROM scored x
        JOIN scope s USING (task_id, chunk)
        CROSS JOIN every
        ORDER BY x.score DESC, ts_rank_cd(s.tsv, every.query) DESC, s.at DESC, s.task_id, s.chunk
        LIMIT $7
        "#,
        scope.org_id,
        scope.owner,
        scope.agents,
        scope.since,
        scope.until,
        query,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| Hit {
            task_id: row.task_id,
            chunk: row.chunk,
            agent: row.agent,
            kind: row.kind,
            conversation: row.conversation,
            at: row.at,
            score: row.score,
            content: row.content,
        })
        .collect())
}

/// The vector pass of a recall search: the chunks of the scope nearest the
/// query's embedding by cosine similarity. Chunks with no embedding, or one
/// of another size, are left out.
///
/// The search is exact: pgvector's distance (migration 0067) is worked out
/// for every chunk of the scope, with no index standing in for them. The
/// query is shaped by what a chunk costs: the question's vector is cast once
/// in a materialized CTE, the distance is one expression that the order
/// reuses, and the size is checked against `embedding_dims`, so a chunk's
/// vector is read from its TOAST table once. On 4,800 vectors of 1,024
/// dimensions that took 83 ms where casting, measuring and sizing in place
/// took 400, and the cosine in SQL over `real[]` 4,500.
pub async fn search_vector(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    embedding: &[f32],
    limit: i64,
) -> Result<Vec<Hit>> {
    // A vector has at least one dimension, so an empty one is no query.
    if embedding.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
        WITH asked AS MATERIALIZED (SELECT $6::real[]::vector AS embedding)
        SELECT c.task_id, c.chunk, c.agent, c.kind, c.conversation, c.at,
               c.embedding <=> (SELECT embedding FROM asked) AS "distance!",
               c.content
        FROM transcript_chunks c
        WHERE c.org_id = $1 AND c.owner = $2
          AND ($3::text[] IS NULL OR c.agent = ANY($3))
          AND ($4::timestamptz IS NULL OR c.at >= $4)
          AND ($5::timestamptz IS NULL OR c.at < $5)
          AND c.embedding_dims = cardinality($6::real[])
        ORDER BY 7, c.at DESC, c.task_id, c.chunk
        LIMIT $7
        "#,
        scope.org_id,
        scope.owner,
        scope.agents,
        scope.since,
        scope.until,
        embedding,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| Hit {
            task_id: row.task_id,
            chunk: row.chunk,
            agent: row.agent,
            kind: row.kind,
            conversation: row.conversation,
            at: row.at,
            score: crate::memory::similarity(row.distance),
            content: row.content,
        })
        .collect())
}

/// What a forget took out of recall.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Forgotten {
    /// Chunks removed from the index.
    pub passages: u64,
    /// Finished turns the index had not read yet and now never will.
    pub turns: u64,
}

/// Takes out of recall what one person's forget names: the conversation
/// `conversation`, what holds `containing` whatever its case, what is both
/// when both are given, or with `everything` and neither, all of it. With
/// nothing named and no `everything`, nothing is removed.
///
/// Indexed chunks that match are deleted; their ledger rows stay, so the
/// turns are not read in again. A finished turn the index has not read yet
/// is entered in the ledger with no chunks when it matches, whole, so a
/// forget that arrives before the indexer is not undone by it. Such a turn
/// is matched on the JSON text of what was asked and answered, so
/// `containing` is compared in its JSON-escaped form there.
pub async fn forget(
    conn: &mut PgConnection,
    org_id: &str,
    owner: &str,
    conversation: Option<&str>,
    containing: Option<&str>,
    everything: bool,
) -> Result<Forgotten> {
    if conversation.is_none() && containing.is_none() && !everything {
        return Ok(Forgotten::default());
    }
    let skipped = sqlx::query!(
        r#"
        INSERT INTO transcript_turns (org_id, task_id, chunks)
        SELECT t.org_id, t.id, 0
        FROM tasks t
        LEFT JOIN sessions s ON s.id = t.session_id
        WHERE t.org_id = $1 AND t.ended_at IS NOT NULL
          AND COALESCE(s.owner, t.trigger->>'by') = $2
          AND ($3::text IS NULL OR COALESCE(t.session_id, t.id) = $3)
          AND ($4::text IS NULL OR position(
                lower(substring(to_json($4::text)::text
                                from 2 for length(to_json($4::text)::text) - 2))
                in lower(t.input::text || ' ' || COALESCE(t.result::text, ''))) > 0)
          AND NOT EXISTS (SELECT 1 FROM transcript_turns x WHERE x.task_id = t.id)
        ON CONFLICT (task_id) DO NOTHING
        "#,
        org_id,
        owner,
        conversation,
        containing,
    )
    .execute(&mut *conn)
    .await?;
    let removed = sqlx::query!(
        r#"
        DELETE FROM transcript_chunks
        WHERE org_id = $1 AND owner = $2
          AND ($3::text IS NULL OR conversation = $3)
          AND ($4::text IS NULL OR position(lower($4) in lower(content)) > 0)
        "#,
        org_id,
        owner,
        conversation,
        containing,
    )
    .execute(conn)
    .await?;
    Ok(Forgotten {
        passages: removed.rows_affected(),
        turns: skipped.rows_affected(),
    })
}
