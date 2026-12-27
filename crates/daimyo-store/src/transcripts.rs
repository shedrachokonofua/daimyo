//! Queries over the recall index (§11c.3).
//!
//! `transcript_chunks` holds what was said in the finished turns of agents
//! that mount a memory store, cut into chunks with the turn's time, so the
//! person who had a conversation can search it later. `transcript_queue` is
//! what the indexer has yet to look at: a trigger enters a task when it
//! succeeds (migration 0065). `transcript_turns` is the ledger of turns the
//! index has read, so a turn is read once.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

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
        let content = jsonb::text(&chunk.content);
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
            content.as_ref(),
            &chunk.embedding,
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(true)
}

/// Records one turn in the recall ledger and writes its text-only chunks with
/// `embedding = NULL` and `embedded = true`.
///
/// Used when an external search backend (such as Delphi) owns semantic
/// indexing: Postgres keeps the scrubbed turn text for `recall_query` virtual
/// tables (`turns`, `fts()`, `fuzzy()`, `snippet()`, `ILIKE`) without calling a
/// local embedder or storing pgvector embeddings, and `embedded = true` keeps
/// `list_unembedded` from retrying local embeddings.
pub async fn index_turn_without_embeddings(
    conn: &mut PgConnection,
    turn: &UnindexedTurn,
    chunks: Vec<String>,
) -> Result<bool> {
    let recorded = sqlx::query(
        r#"
        INSERT INTO transcript_turns (org_id, task_id, chunks, embedded)
        VALUES ($1, $2, $3, true)
        ON CONFLICT (task_id) DO NOTHING
        "#,
    )
    .bind(&turn.org_id)
    .bind(&turn.task_id)
    .bind(chunks.len() as i32)
    .execute(&mut *conn)
    .await?;
    if recorded.rows_affected() == 0 {
        return Ok(false);
    }
    let (kind, conversation) = match &turn.session_id {
        Some(session) => ("session", session.as_str()),
        None => ("task", turn.task_id.as_str()),
    };
    for (index, content) in chunks.into_iter().enumerate() {
        sqlx::query(
            r#"
            INSERT INTO transcript_chunks
                (org_id, project, agent, owner, kind, conversation, task_id, at, chunk,
                 content, embedding)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULL)
            "#,
        )
        .bind(&turn.org_id)
        .bind(&turn.project)
        .bind(&turn.agent)
        .bind(&turn.owner)
        .bind(kind)
        .bind(conversation)
        .bind(&turn.task_id)
        .bind(turn.ended_at)
        .bind(index as i32)
        .bind(jsonb::text(&content).as_ref())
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
    // Recall holds cleaned text, so the needle is matched in the same form.
    let containing = jsonb::text_opt(containing);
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
        containing.as_deref(),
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
        containing.as_deref(),
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        r#"
        DELETE FROM transcript_tool_calls
        WHERE org_id = $1 AND owner = $2
          AND ($3::text IS NULL OR conversation = $3)
          AND ($4::text IS NULL
               OR position(lower($4) in lower(tool_name || ' ' || args_summary || ' ' || result_summary)) > 0)
        "#,
    )
    .bind(org_id)
    .bind(owner)
    .bind(conversation)
    .bind(containing.as_deref())
    .execute(conn)
    .await?;
    Ok(Forgotten {
        passages: removed.rows_affected(),
        turns: skipped.rows_affected(),
    })
}

/// Lists `(task_id, turn_seq)` pairs for indexed recall turns matching a
/// [`forget`] request, so an external search backend (such as Delphi) can
/// delete the corresponding turn records (`turn:<task_id>:<turn_seq>`).
pub async fn list_forget_turns(
    conn: &mut PgConnection,
    org_id: &str,
    owner: &str,
    conversation: Option<&str>,
    containing: Option<&str>,
    everything: bool,
) -> Result<Vec<(String, i32)>> {
    if conversation.is_none() && containing.is_none() && !everything {
        return Ok(Vec::new());
    }
    let containing = jsonb::text_opt(containing);
    let rows = sqlx::query(
        r#"
        SELECT DISTINCT t.id AS task_id,
               (SELECT COUNT(*)::int FROM tasks t2
                WHERE t2.org_id = t.org_id
                  AND COALESCE(t2.session_id, t2.id) = COALESCE(t.session_id, t.id)
                  AND t2.ended_at IS NOT NULL
                  AND (t2.created_at, t2.id) <= (t.created_at, t.id)) AS turn_seq
        FROM tasks t
        LEFT JOIN sessions s ON s.id = t.session_id
        JOIN transcript_turns tt ON tt.task_id = t.id AND tt.chunks > 0
        WHERE t.org_id = $1
          AND t.ended_at IS NOT NULL
          AND COALESCE(s.owner, t.trigger->>'by') = $2
          AND ($3::text IS NULL OR COALESCE(t.session_id, t.id) = $3)
          AND ($4::text IS NULL OR EXISTS (
              SELECT 1 FROM transcript_chunks c
              WHERE c.org_id = $1
                AND c.owner = $2
                AND c.task_id = t.id
                AND position(lower($4) in lower(c.content)) > 0
          ))
        ORDER BY t.id
        "#,
    )
    .bind(org_id)
    .bind(owner)
    .bind(conversation)
    .bind(containing.as_deref())
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let task_id: String = row.try_get("task_id")?;
            let turn_seq: i32 = row.try_get("turn_seq")?;
            Ok((task_id, turn_seq.max(1)))
        })
        .collect()
}

/// Lists up to `limit` most-recent task IDs within `scope` that invoked `tool`
/// (exact name or `<server>__<tool>` suffix), optionally narrowed to one
/// `conversation`. Used to push tool filtering down to external search backends.
pub async fn task_ids_for_tool(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    conversation: Option<&str>,
    tool: &str,
    limit: i64,
) -> Result<Vec<String>> {
    let rows = sqlx::query(
        r#"
        SELECT task_id
        FROM (
            SELECT tc.task_id, MAX(tc.at) AS latest_at
            FROM transcript_tool_calls tc
            WHERE tc.org_id = $1 AND tc.owner = $2
              AND ($3::text[] IS NULL OR tc.agent = ANY($3))
              AND ($4::timestamptz IS NULL OR tc.at >= $4)
              AND ($5::timestamptz IS NULL OR tc.at < $5)
              AND ($6::text IS NULL OR tc.conversation = $6)
              AND (tc.tool_name = $7 OR tc.tool_name LIKE '%__' || $7)
            GROUP BY tc.task_id
        ) matched
        ORDER BY matched.latest_at DESC, matched.task_id DESC
        LIMIT $8
        "#,
    )
    .bind(scope.org_id)
    .bind(scope.owner)
    .bind(scope.agents)
    .bind(scope.since)
    .bind(scope.until)
    .bind(conversation)
    .bind(tool)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| Ok(row.try_get::<String, _>("task_id")?))
        .collect()
}

/// One structured tool call extracted from a finished turn, already scrubbed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewToolCall {
    /// 1-based index of the call within its turn.
    pub call_index: i32,
    /// Tool name as recorded in the `tool_call` event.
    pub tool_name: String,
    /// Whether the tool call succeeded.
    pub ok: bool,
    /// Compact scrubbed summary of arguments.
    pub args_summary: String,
    /// Compact scrubbed summary of result or error.
    pub result_summary: String,
}

/// Metadata needed to archive-resolve and number a turn during recall indexing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnMeta {
    /// When the turn task was created (used to locate archived S3 `events.jsonl`).
    pub created_at: DateTime<Utc>,
    /// 1-based chronological turn sequence within its conversation.
    pub turn_seq: i32,
}

/// Loads `created_at` and 1-based `turn_seq` for each task in `task_ids`.
pub async fn turn_metadata(
    conn: &mut PgConnection,
    task_ids: &[String],
) -> Result<HashMap<String, TurnMeta>> {
    if task_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        r#"
        SELECT t.id, t.created_at,
               (SELECT COUNT(*)::int FROM tasks t2
                WHERE t2.org_id = t.org_id
                  AND COALESCE(t2.session_id, t2.id) = COALESCE(t.session_id, t.id)
                  AND t2.ended_at IS NOT NULL
                  AND (t2.created_at, t2.id) <= (t.created_at, t.id)) AS turn_seq
        FROM tasks t
        WHERE t.id = ANY($1)
        "#,
    )
    .bind(task_ids)
    .fetch_all(conn)
    .await?;
    let mut map = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: String = row.try_get("id")?;
        let created_at: DateTime<Utc> = row.try_get("created_at")?;
        let turn_seq: i32 = row.try_get("turn_seq")?;
        map.insert(
            id,
            TurnMeta {
                created_at,
                turn_seq: turn_seq.max(1),
            },
        );
    }
    Ok(map)
}

/// Looks up 1-based `turn_seq` within each conversation for a set of task IDs.
pub async fn turn_seqs_for_tasks(
    conn: &mut PgConnection,
    org_id: &str,
    task_ids: &[String],
) -> Result<HashMap<String, i32>> {
    if task_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        r#"
        SELECT t.id,
               (SELECT COUNT(*)::int FROM tasks t2
                WHERE t2.org_id = t.org_id
                  AND COALESCE(t2.session_id, t2.id) = COALESCE(t.session_id, t.id)
                  AND t2.ended_at IS NOT NULL
                  AND (t2.created_at, t2.id) <= (t.created_at, t.id)) AS turn_seq
        FROM tasks t
        WHERE t.org_id = $1 AND t.id = ANY($2)
        "#,
    )
    .bind(org_id)
    .bind(task_ids)
    .fetch_all(conn)
    .await?;
    let mut map = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: String = row.try_get("id")?;
        let turn_seq: i32 = row.try_get("turn_seq")?;
        map.insert(id, turn_seq.max(1));
    }
    Ok(map)
}

/// Inserts scrubbed structured tool calls for an indexed turn.
pub async fn insert_tool_calls(
    conn: &mut PgConnection,
    turn: &UnindexedTurn,
    turn_seq: i32,
    calls: &[NewToolCall],
) -> Result<()> {
    if calls.is_empty() {
        return Ok(());
    }
    let (kind, conversation) = match &turn.session_id {
        Some(session) => ("session", session.as_str()),
        None => ("task", turn.task_id.as_str()),
    };
    for call in calls {
        sqlx::query(
            r#"
            INSERT INTO transcript_tool_calls
                (org_id, project, agent, owner, kind, conversation, task_id,
                 turn_seq, call_index, at, tool_name, ok, args_summary, result_summary)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            ON CONFLICT (task_id, call_index) DO NOTHING
            "#,
        )
        .bind(&turn.org_id)
        .bind(&turn.project)
        .bind(&turn.agent)
        .bind(&turn.owner)
        .bind(kind)
        .bind(conversation)
        .bind(&turn.task_id)
        .bind(turn_seq)
        .bind(call.call_index)
        .bind(turn.ended_at)
        .bind(jsonb::text(&call.tool_name).as_ref())
        .bind(call.ok)
        .bind(jsonb::text(&call.args_summary).as_ref())
        .bind(jsonb::text(&call.result_summary).as_ref())
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Optional extra filters on recall search (`conversation` and `tool`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchFilters<'a> {
    /// Restrict hits to one conversation id (session id or standalone task id).
    pub conversation: Option<&'a str>,
    /// Restrict hits to turns that invoked this tool (exact or suffix match).
    pub tool: Option<&'a str>,
}

/// Full-text recall search with optional `conversation` and `tool` filters.
pub async fn search_lexical_filtered(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    filters: &SearchFilters<'_>,
    query: &str,
    limit: i64,
) -> Result<Vec<Hit>> {
    let rows = sqlx::query(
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
              AND ($8::text IS NULL OR c.conversation = $8)
              AND ($9::text IS NULL OR EXISTS (
                  SELECT 1 FROM transcript_tool_calls tc
                  WHERE tc.org_id = c.org_id
                    AND tc.task_id = c.task_id
                    AND (tc.tool_name = $9 OR tc.tool_name LIKE '%__' || $9)
              ))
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
        SELECT s.task_id, s.chunk, s.agent, s.kind, s.conversation, s.at, x.score, s.content
        FROM scored x
        JOIN scope s USING (task_id, chunk)
        CROSS JOIN every
        ORDER BY x.score DESC, ts_rank_cd(s.tsv, every.query) DESC, s.at DESC, s.task_id, s.chunk
        LIMIT $7
        "#,
    )
    .bind(scope.org_id)
    .bind(scope.owner)
    .bind(scope.agents)
    .bind(scope.since)
    .bind(scope.until)
    .bind(query)
    .bind(limit)
    .bind(filters.conversation)
    .bind(filters.tool)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(Hit {
                task_id: row.try_get("task_id")?,
                chunk: row.try_get("chunk")?,
                agent: row.try_get("agent")?,
                kind: row.try_get("kind")?,
                conversation: row.try_get("conversation")?,
                at: row.try_get("at")?,
                score: row.try_get("score")?,
                content: row.try_get("content")?,
            })
        })
        .collect()
}

/// Vector recall search with optional `conversation` and `tool` filters.
pub async fn search_vector_filtered(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    filters: &SearchFilters<'_>,
    embedding: &[f32],
    limit: i64,
) -> Result<Vec<Hit>> {
    if embedding.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        WITH asked AS MATERIALIZED (SELECT $6::real[]::vector AS embedding)
        SELECT c.task_id, c.chunk, c.agent, c.kind, c.conversation, c.at,
               (c.embedding <=> (SELECT embedding FROM asked))::float8 AS distance,
               c.content
        FROM transcript_chunks c
        WHERE c.org_id = $1 AND c.owner = $2
          AND ($3::text[] IS NULL OR c.agent = ANY($3))
          AND ($4::timestamptz IS NULL OR c.at >= $4)
          AND ($5::timestamptz IS NULL OR c.at < $5)
          AND ($8::text IS NULL OR c.conversation = $8)
          AND ($9::text IS NULL OR EXISTS (
              SELECT 1 FROM transcript_tool_calls tc
              WHERE tc.org_id = c.org_id
                AND tc.task_id = c.task_id
                AND (tc.tool_name = $9 OR tc.tool_name LIKE '%__' || $9)
          ))
          AND c.embedding_dims = cardinality($6::real[])
        ORDER BY 7, c.at DESC, c.task_id, c.chunk
        LIMIT $7
        "#,
    )
    .bind(scope.org_id)
    .bind(scope.owner)
    .bind(scope.agents)
    .bind(scope.since)
    .bind(scope.until)
    .bind(embedding)
    .bind(limit)
    .bind(filters.conversation)
    .bind(filters.tool)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let distance: f64 = row.try_get("distance")?;
            Ok(Hit {
                task_id: row.try_get("task_id")?,
                chunk: row.try_get("chunk")?,
                agent: row.try_get("agent")?,
                kind: row.try_get("kind")?,
                conversation: row.try_get("conversation")?,
                at: row.try_get("at")?,
                score: crate::memory::similarity(distance),
                content: row.try_get("content")?,
            })
        })
        .collect()
}

/// Summary row of one conversation returned by [`list_conversations`].
#[derive(Clone, Debug, PartialEq)]
pub struct ConversationRow {
    /// Session id or standalone task id.
    pub conversation: String,
    /// `session` or `task`.
    pub kind: String,
    /// Agent name.
    pub agent: String,
    /// Timestamp of the first finished turn.
    pub started_at: DateTime<Utc>,
    /// Timestamp of the last finished turn.
    pub ended_at: DateTime<Utc>,
    /// Total finished turns in the conversation.
    pub turn_count: i64,
    /// Raw JSON input of the first turn (for rendering a preview).
    pub first_input: Value,
}

/// One grouped rollup bucket returned by [`list_conversations_grouped`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupCountRow {
    /// Bucket label (`agent` name, `YYYY-MM-DD` UTC day, or `tool_name`).
    pub key: String,
    /// Distinct conversations in this bucket.
    pub conversations: i64,
    /// Total finished turns in this bucket.
    pub turns: i64,
    /// Total tool calls (populated when `group_by = "tool"`).
    pub calls: Option<i64>,
}

/// Lists authorized past conversations, newest first, with optional filters.
pub async fn list_conversations(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    tool: Option<&str>,
    status: Option<&str>,
    limit: i64,
) -> Result<Vec<ConversationRow>> {
    let rows = sqlx::query(
        r#"
        WITH scoped_turns AS (
            SELECT t.id, t.project, t.agent, t.session_id, t.state, t.input,
                   t.created_at, t.ended_at,
                   CASE WHEN t.session_id IS NOT NULL THEN 'session' ELSE 'task' END AS kind,
                   COALESCE(t.session_id, t.id) AS conversation
            FROM tasks t
            LEFT JOIN sessions s ON s.id = t.session_id
            WHERE t.org_id = $1
              AND t.ended_at IS NOT NULL
              AND COALESCE(s.owner, t.trigger->>'by') = $2
              AND ($3::text[] IS NULL OR t.agent = ANY($3))
              AND NOT EXISTS (
                  SELECT 1 FROM transcript_turns x
                  WHERE x.task_id = t.id AND x.chunks = 0
              )
        ),
        grouped AS (
            SELECT conversation,
                   MIN(kind) AS kind,
                   MIN(agent) AS agent,
                   MIN(created_at) AS started_at,
                   MAX(ended_at) AS ended_at,
                   COUNT(*)::bigint AS turn_count,
                   (ARRAY_AGG(input ORDER BY created_at ASC, id ASC))[1] AS first_input,
                   BOOL_OR(state <> 'succeeded') AS has_failed_turn,
                   EXISTS (
                       SELECT 1 FROM transcript_tool_calls tc
                       WHERE tc.org_id = $1 AND tc.owner = $2
                         AND tc.conversation = scoped_turns.conversation
                         AND NOT tc.ok
                   ) AS has_failed_tool
            FROM scoped_turns
            GROUP BY conversation
        )
        SELECT g.conversation, g.kind, g.agent, g.started_at, g.ended_at, g.turn_count, g.first_input
        FROM grouped g
        WHERE ($4::timestamptz IS NULL OR g.ended_at >= $4)
          AND ($5::timestamptz IS NULL OR g.ended_at < $5)
          AND ($6::text IS NULL OR EXISTS (
              SELECT 1 FROM transcript_tool_calls tc
              WHERE tc.org_id = $1 AND tc.owner = $2
                AND tc.conversation = g.conversation
                AND (tc.tool_name = $6 OR tc.tool_name LIKE '%__' || $6)
          ))
          AND ($7::text IS NULL
               OR ($7 = 'ok' AND NOT g.has_failed_turn AND NOT g.has_failed_tool)
               OR ($7 = 'error' AND (g.has_failed_turn OR g.has_failed_tool)))
        ORDER BY g.ended_at DESC, g.conversation DESC
        LIMIT $8
        "#,
    )
    .bind(scope.org_id)
    .bind(scope.owner)
    .bind(scope.agents)
    .bind(scope.since)
    .bind(scope.until)
    .bind(tool)
    .bind(status)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(ConversationRow {
                conversation: row.try_get("conversation")?,
                kind: row.try_get("kind")?,
                agent: row.try_get("agent")?,
                started_at: row.try_get("started_at")?,
                ended_at: row.try_get("ended_at")?,
                turn_count: row.try_get("turn_count")?,
                first_input: row.try_get("first_input")?,
            })
        })
        .collect()
}

/// Lightweight rollup counts grouped by `agent`, `day`, or `tool`.
pub async fn list_conversations_grouped(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    tool: Option<&str>,
    status: Option<&str>,
    group_by: &str,
    limit: i64,
) -> Result<Vec<GroupCountRow>> {
    if group_by == "tool" {
        let rows = sqlx::query(
            r#"
            SELECT tc.tool_name AS key,
                   COUNT(DISTINCT tc.conversation)::bigint AS conversations,
                   COUNT(DISTINCT tc.task_id)::bigint AS turns,
                   COUNT(*)::bigint AS calls
            FROM transcript_tool_calls tc
            WHERE tc.org_id = $1 AND tc.owner = $2
              AND ($3::text[] IS NULL OR tc.agent = ANY($3))
              AND ($4::timestamptz IS NULL OR tc.at >= $4)
              AND ($5::timestamptz IS NULL OR tc.at < $5)
              AND ($6::text IS NULL OR tc.tool_name = $6 OR tc.tool_name LIKE '%__' || $6)
              AND ($7::text IS NULL
                   OR ($7 = 'ok' AND tc.ok)
                   OR ($7 = 'error' AND NOT tc.ok))
            GROUP BY tc.tool_name
            ORDER BY calls DESC, tc.tool_name ASC
            LIMIT $8
            "#,
        )
        .bind(scope.org_id)
        .bind(scope.owner)
        .bind(scope.agents)
        .bind(scope.since)
        .bind(scope.until)
        .bind(tool)
        .bind(status)
        .bind(limit)
        .fetch_all(conn)
        .await?;
        return rows
            .into_iter()
            .map(|row| {
                Ok(GroupCountRow {
                    key: row.try_get("key")?,
                    conversations: row.try_get("conversations")?,
                    turns: row.try_get("turns")?,
                    calls: Some(row.try_get("calls")?),
                })
            })
            .collect();
    }

    let sql: &'static str = match group_by {
        "agent" => {
            r#"
            WITH scoped_turns AS (
                SELECT t.id, t.agent, t.session_id, t.state, t.ended_at,
                       COALESCE(t.session_id, t.id) AS conversation
                FROM tasks t
                LEFT JOIN sessions s ON s.id = t.session_id
                WHERE t.org_id = $1
                  AND t.ended_at IS NOT NULL
                  AND COALESCE(s.owner, t.trigger->>'by') = $2
                  AND ($3::text[] IS NULL OR t.agent = ANY($3))
                  AND NOT EXISTS (
                      SELECT 1 FROM transcript_turns x
                      WHERE x.task_id = t.id AND x.chunks = 0
                  )
            ),
            grouped AS (
                SELECT conversation,
                       MIN(agent) AS agent,
                       MAX(ended_at) AS ended_at,
                       COUNT(*)::bigint AS turn_count,
                       BOOL_OR(state <> 'succeeded') AS has_failed_turn,
                       EXISTS (
                           SELECT 1 FROM transcript_tool_calls tc
                           WHERE tc.org_id = $1 AND tc.owner = $2
                             AND tc.conversation = scoped_turns.conversation
                             AND NOT tc.ok
                       ) AS has_failed_tool
                FROM scoped_turns
                GROUP BY conversation
            )
            SELECT g.agent AS key,
                   COUNT(*)::bigint AS conversations,
                   COALESCE(SUM(g.turn_count), 0)::bigint AS turns
            FROM grouped g
            WHERE ($4::timestamptz IS NULL OR g.ended_at >= $4)
              AND ($5::timestamptz IS NULL OR g.ended_at < $5)
              AND ($6::text IS NULL OR EXISTS (
                  SELECT 1 FROM transcript_tool_calls tc
                  WHERE tc.org_id = $1 AND tc.owner = $2
                    AND tc.conversation = g.conversation
                    AND (tc.tool_name = $6 OR tc.tool_name LIKE '%__' || $6)
              ))
              AND ($7::text IS NULL
                   OR ($7 = 'ok' AND NOT g.has_failed_turn AND NOT g.has_failed_tool)
                   OR ($7 = 'error' AND (g.has_failed_turn OR g.has_failed_tool)))
            GROUP BY 1
            ORDER BY conversations DESC, key ASC
            LIMIT $8
            "#
        }
        "day" => {
            r#"
            WITH scoped_turns AS (
                SELECT t.id, t.agent, t.session_id, t.state, t.ended_at,
                       COALESCE(t.session_id, t.id) AS conversation
                FROM tasks t
                LEFT JOIN sessions s ON s.id = t.session_id
                WHERE t.org_id = $1
                  AND t.ended_at IS NOT NULL
                  AND COALESCE(s.owner, t.trigger->>'by') = $2
                  AND ($3::text[] IS NULL OR t.agent = ANY($3))
                  AND NOT EXISTS (
                      SELECT 1 FROM transcript_turns x
                      WHERE x.task_id = t.id AND x.chunks = 0
                  )
            ),
            grouped AS (
                SELECT conversation,
                       MIN(agent) AS agent,
                       MAX(ended_at) AS ended_at,
                       COUNT(*)::bigint AS turn_count,
                       BOOL_OR(state <> 'succeeded') AS has_failed_turn,
                       EXISTS (
                           SELECT 1 FROM transcript_tool_calls tc
                           WHERE tc.org_id = $1 AND tc.owner = $2
                             AND tc.conversation = scoped_turns.conversation
                             AND NOT tc.ok
                       ) AS has_failed_tool
                FROM scoped_turns
                GROUP BY conversation
            )
            SELECT to_char(g.ended_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS key,
                   COUNT(*)::bigint AS conversations,
                   COALESCE(SUM(g.turn_count), 0)::bigint AS turns
            FROM grouped g
            WHERE ($4::timestamptz IS NULL OR g.ended_at >= $4)
              AND ($5::timestamptz IS NULL OR g.ended_at < $5)
              AND ($6::text IS NULL OR EXISTS (
                  SELECT 1 FROM transcript_tool_calls tc
                  WHERE tc.org_id = $1 AND tc.owner = $2
                    AND tc.conversation = g.conversation
                    AND (tc.tool_name = $6 OR tc.tool_name LIKE '%__' || $6)
              ))
              AND ($7::text IS NULL
                   OR ($7 = 'ok' AND NOT g.has_failed_turn AND NOT g.has_failed_tool)
                   OR ($7 = 'error' AND (g.has_failed_turn OR g.has_failed_tool)))
            GROUP BY 1
            ORDER BY key DESC
            LIMIT $8
            "#
        }
        _ => return Ok(Vec::new()),
    };
    let rows = sqlx::query(sql)
        .bind(scope.org_id)
        .bind(scope.owner)
        .bind(scope.agents)
        .bind(scope.since)
        .bind(scope.until)
        .bind(tool)
        .bind(status)
        .bind(limit)
        .fetch_all(conn)
        .await?;
    rows.into_iter()
        .map(|row| {
            Ok(GroupCountRow {
                key: row.try_get("key")?,
                conversations: row.try_get("conversations")?,
                turns: row.try_get("turns")?,
                calls: None,
            })
        })
        .collect()
}

/// One finished turn of an authorized conversation for `recall_read`.
#[derive(Clone, Debug, PartialEq)]
pub struct ConversationTurnRow {
    /// Task id of the turn.
    pub task_id: String,
    /// Project the task ran in.
    pub project: String,
    /// Agent that answered.
    pub agent: String,
    /// `session` or `task`.
    pub kind: String,
    /// Who started the turn (`user:...` or trigger principal).
    pub by: String,
    /// What was asked.
    pub input: Value,
    /// What was answered.
    pub result: Option<Value>,
    /// When the turn started.
    pub created_at: DateTime<Utc>,
    /// When the turn ended.
    pub ended_at: DateTime<Utc>,
}

/// Loads all finished turns of `conversation` if and only if the conversation
/// belongs to `scope.owner` and an agent in `scope.agents`.
pub async fn conversation_turns(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    conversation: &str,
) -> Result<Vec<ConversationTurnRow>> {
    let rows = sqlx::query(
        r#"
        SELECT t.id, t.project, t.agent,
               CASE WHEN t.session_id IS NOT NULL THEN 'session' ELSE 'task' END AS kind,
               COALESCE(t.trigger->>'by', s.owner, '') AS by,
               t.input, t.result, t.created_at, t.ended_at
        FROM tasks t
        LEFT JOIN sessions s ON s.id = t.session_id
        WHERE t.org_id = $1
          AND COALESCE(t.session_id, t.id) = $2
          AND t.ended_at IS NOT NULL
          AND COALESCE(s.owner, t.trigger->>'by') = $3
          AND ($4::text[] IS NULL OR t.agent = ANY($4))
          AND NOT EXISTS (
              SELECT 1 FROM transcript_turns x
              WHERE x.task_id = t.id AND x.chunks = 0
          )
        ORDER BY t.created_at ASC, t.id ASC
        "#,
    )
    .bind(scope.org_id)
    .bind(conversation)
    .bind(scope.owner)
    .bind(scope.agents)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(ConversationTurnRow {
                task_id: row.try_get("id")?,
                project: row.try_get("project")?,
                agent: row.try_get("agent")?,
                kind: row.try_get("kind")?,
                by: row.try_get("by")?,
                input: row.try_get("input")?,
                result: row.try_get("result")?,
                created_at: row.try_get("created_at")?,
                ended_at: row.try_get("ended_at")?,
            })
        })
        .collect()
}

/// A typed user bind parameter (`$6..`) passed to [`execute_recall_sql`].
#[derive(Clone, Debug, PartialEq)]
pub enum RecallSqlParam {
    /// Bound as `text`.
    Text(String),
    /// Bound as `int4`.
    Int32(i32),
    /// Bound as `int8`.
    Int64(i64),
    /// Bound as `float8`.
    Float64(f64),
    /// Bound as `bool`.
    Bool(bool),
    /// Bound as `real[]` (cast to `::vector` by the compiled query).
    VecF32(Vec<f32>),
    /// Bound as `text[]` (for external semantic score `unnest()` CTEs).
    VecText(Vec<String>),
    /// Bound as `double precision[]` (for external semantic score `unnest()` CTEs).
    VecF64(Vec<f64>),
}

/// Raw decoded columns and rows returned by [`execute_recall_sql`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RawSqlRows {
    /// Column names in projection order.
    pub columns: Vec<String>,
    /// Decoded JSON cell values per row.
    pub rows: Vec<Vec<Value>>,
}

/// Executes a pre-compiled, AST-validated, tenant-scoped `recall_query` SQL
/// statement inside a read-only Postgres transaction with bounded timeouts and
/// work memory.
///
/// The compiled SQL binds `$1..=$5` to `scope` (`org_id`, `owner`, `agents`,
/// `since`, `until`) and `$6..` to `params`.
pub async fn execute_recall_sql(
    conn: &mut PgConnection,
    scope: &Scope<'_>,
    compiled_sql: &str,
    params: &[RecallSqlParam],
    timeout_ms: u64,
) -> Result<RawSqlRows> {
    // Enforce read-only execution, wall-clock timeout, lock timeout, and
    // bounded sort/hash memory for the remainder of this transaction.
    sqlx::query("SET LOCAL transaction_read_only = on")
        .execute(&mut *conn)
        .await?;
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(format!("{timeout_ms}ms"))
        .execute(&mut *conn)
        .await?;
    sqlx::query("SET LOCAL lock_timeout = '500ms'")
        .execute(&mut *conn)
        .await?;
    sqlx::query("SET LOCAL work_mem = '8MB'")
        .execute(&mut *conn)
        .await?;

    // SAFETY: `compiled_sql` is emitted exclusively by `daimyo_engine::recall_sql`'s
    // AST allowlist compiler with all user literals bound via `$6..` parameters.
    let mut q = sqlx::query(sqlx::AssertSqlSafe(compiled_sql))
        .bind(scope.org_id)
        .bind(scope.owner)
        .bind(scope.agents)
        .bind(scope.since)
        .bind(scope.until);
    for param in params {
        q = match param {
            RecallSqlParam::Text(v) => q.bind(v.as_str()),
            RecallSqlParam::Int32(v) => q.bind(*v),
            RecallSqlParam::Int64(v) => q.bind(*v),
            RecallSqlParam::Float64(v) => q.bind(*v),
            RecallSqlParam::Bool(v) => q.bind(*v),
            RecallSqlParam::VecF32(v) => q.bind(v.as_slice()),
            RecallSqlParam::VecText(v) => q.bind(v.as_slice()),
            RecallSqlParam::VecF64(v) => q.bind(v.as_slice()),
        };
    }

    let pg_rows = q.fetch_all(&mut *conn).await?;
    let Some(first) = pg_rows.first() else {
        return Ok(RawSqlRows::default());
    };
    let columns: Vec<String> = first
        .columns()
        .iter()
        .map(|col| sqlx::Column::name(col).to_owned())
        .collect();
    let col_count = columns.len();
    let mut rows = Vec::with_capacity(pg_rows.len());
    for row in &pg_rows {
        let mut cells = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            cells.push(decode_pg_cell(row, idx));
        }
        rows.push(cells);
    }
    Ok(RawSqlRows { columns, rows })
}

fn decode_pg_cell(row: &sqlx::postgres::PgRow, idx: usize) -> Value {
    use sqlx::{Column, TypeInfo, ValueRef};
    let raw = match row.try_get_raw(idx) {
        Ok(raw) => raw,
        Err(_) => return Value::Null,
    };
    if raw.is_null() {
        return Value::Null;
    }
    let type_name = row.column(idx).type_info().name();
    match type_name {
        "BOOL" => row
            .try_get::<bool, _>(idx)
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        "INT2" => row
            .try_get::<i16, _>(idx)
            .map(Value::from)
            .unwrap_or(Value::Null),
        "INT4" => row
            .try_get::<i32, _>(idx)
            .map(Value::from)
            .unwrap_or(Value::Null),
        "INT8" => row
            .try_get::<i64, _>(idx)
            .map(Value::from)
            .unwrap_or(Value::Null),
        "FLOAT4" => row
            .try_get::<f32, _>(idx)
            .ok()
            .and_then(|v| serde_json::Number::from_f64(f64::from(v)).map(Value::Number))
            .unwrap_or(Value::Null),
        "FLOAT8" => row
            .try_get::<f64, _>(idx)
            .ok()
            .and_then(|v| serde_json::Number::from_f64(v).map(Value::Number))
            .unwrap_or(Value::Null),
        "NUMERIC" => row
            .try_get::<rust_decimal::Decimal, _>(idx)
            .ok()
            .map(|d| {
                if let Some(f) = rust_decimal::prelude::ToPrimitive::to_f64(&d)
                    && let Some(n) = serde_json::Number::from_f64(f)
                {
                    return Value::Number(n);
                }
                Value::String(d.to_string())
            })
            .unwrap_or(Value::Null),
        "TIMESTAMPTZ" => row
            .try_get::<DateTime<Utc>, _>(idx)
            .map(|dt| Value::String(dt.to_rfc3339()))
            .unwrap_or(Value::Null),
        "TIMESTAMP" => row
            .try_get::<chrono::NaiveDateTime, _>(idx)
            .map(|dt| Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string()))
            .unwrap_or(Value::Null),
        "DATE" => row
            .try_get::<chrono::NaiveDate, _>(idx)
            .map(|d| Value::String(d.to_string()))
            .unwrap_or(Value::Null),
        "JSON" | "JSONB" => row.try_get::<Value, _>(idx).unwrap_or(Value::Null),
        "TEXT[]" | "_TEXT" | "VARCHAR[]" | "_VARCHAR" => row
            .try_get::<Vec<Option<String>>, _>(idx)
            .map(|items| {
                Value::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(Value::String).unwrap_or(Value::Null))
                        .collect(),
                )
            })
            .unwrap_or(Value::Null),
        "INT4[]" | "_INT4" => row
            .try_get::<Vec<Option<i32>>, _>(idx)
            .map(|items| {
                Value::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(Value::from).unwrap_or(Value::Null))
                        .collect(),
                )
            })
            .unwrap_or(Value::Null),
        "INT8[]" | "_INT8" => row
            .try_get::<Vec<Option<i64>>, _>(idx)
            .map(|items| {
                Value::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(Value::from).unwrap_or(Value::Null))
                        .collect(),
                )
            })
            .unwrap_or(Value::Null),
        "INTERVAL" => row
            .try_get::<sqlx::postgres::types::PgInterval, _>(idx)
            .map(|iv| {
                let secs = iv.microseconds as f64 / 1_000_000.0;
                Value::String(format!("{}m {}d {:.3}s", iv.months, iv.days, secs))
            })
            .unwrap_or(Value::Null),
        _ => row
            .try_get::<String, _>(idx)
            .map(Value::String)
            .unwrap_or(Value::Null),
    }
}
