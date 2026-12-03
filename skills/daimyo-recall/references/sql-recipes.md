# `recall_query` Postgres SQL Recipes

All recipes run directly against your authorized `conversations`, `turns`, and `tool_calls` tables with zero snapshot cap. Prefer `snippet()` or `LEFT(..., 250)` in listings, then call `recall_read` on specific `conv:<id>#t<n>` hits when verbatim context is needed.

## 1. Hybrid Search (FTS + Trigram `ILIKE` + `pgvector` Semantic Rank + Snippets)

```sql
SELECT t.conversation,
       t.turn_seq,
       t.agent,
       t.at,
       semantic_score('deployment failed due to upload size limit') AS sem,
       fts_rank(t.text, '413 OR payload') AS kw,
       snippet(t.text, '413 OR payload') AS excerpt
FROM turns t
WHERE t.at >= NOW() - INTERVAL '30 days'
  AND (fts(t.text, '413 OR payload') OR t.text ILIKE '%DefaultBodyLimit%')
ORDER BY sem DESC, kw DESC
LIMIT 15
```

## 2. Substring / Error-Code / ID / Typo Search (`pg_trgm`)

Use when `fts()` misses punctuation, IDs, filenames, URLs, or `snake_case` names:

```sql
SELECT conversation, turn_seq, tool_name, ok, at, LEFT(result_summary, 240) AS result_preview
FROM tool_calls
WHERE tool_name ILIKE '%deskplane%'
  AND (result_summary ILIKE '%ECONNREFUSED%' OR fuzzy(result_summary, 'connection refused') > 0.35)
ORDER BY at DESC
LIMIT 20
```

## 3. Tool Reliability & Failure Rate Audit

```sql
SELECT tool_name,
       COUNT(*) AS total_calls,
       COUNT(*) FILTER (WHERE NOT ok) AS failures,
       ROUND(100.0 * COUNT(*) FILTER (WHERE NOT ok) / NULLIF(COUNT(*), 0), 1) AS fail_pct,
       MAX(at) AS last_used
FROM tool_calls
WHERE at >= NOW() - INTERVAL '14 days'
GROUP BY tool_name
HAVING COUNT(*) >= 3
ORDER BY failures DESC, total_calls DESC
LIMIT 30
```

## 4. Latest Failure Per Tool (Window Function `ROW_NUMBER`)

```sql
WITH ranked AS (
  SELECT conversation, turn_seq, call_index, agent, tool_name, at,
         LEFT(args_summary, 160) AS args,
         LEFT(result_summary, 240) AS err,
         ROW_NUMBER() OVER (PARTITION BY tool_name ORDER BY at DESC) AS rn
  FROM tool_calls
  WHERE NOT ok AND at >= NOW() - INTERVAL '30 days'
)
SELECT conversation, turn_seq, agent, tool_name, at, args, err
FROM ranked
WHERE rn = 1
ORDER BY at DESC
LIMIT 25
```

## 5. Join Failed Tool Calls With the Turn's Assistant Context

```sql
SELECT tc.conversation,
       tc.turn_seq,
       tc.tool_name,
       tc.at,
       LEFT(tc.result_summary, 200) AS tool_err,
       LEFT(t.text, 250) AS turn_excerpt
FROM tool_calls tc
JOIN turns t ON t.task_id = tc.task_id
WHERE NOT tc.ok
  AND tc.at >= NOW() - INTERVAL '7 days'
ORDER BY tc.at DESC
LIMIT 20
```

## 6. Turn Right Before & After a Matching Event (`LAG` / `LEAD`)

```sql
WITH timeline AS (
  SELECT conversation,
         turn_seq,
         at,
         LEFT(text, 200) AS excerpt,
         LAG(LEFT(text, 160)) OVER (PARTITION BY conversation ORDER BY turn_seq) AS prev_turn,
         LEAD(LEFT(text, 160)) OVER (PARTITION BY conversation ORDER BY turn_seq) AS next_turn,
         fts(text, 'rollback OR revert') AS matched
  FROM turns
  WHERE at >= NOW() - INTERVAL '30 days'
)
SELECT conversation, turn_seq, at, prev_turn, excerpt, next_turn
FROM timeline
WHERE matched
ORDER BY at DESC
LIMIT 10
```

## 7. Daily Activity Rollup Across Agents

```sql
SELECT DATE_TRUNC('day', at)::date AS day,
       agent,
       COUNT(DISTINCT conversation) AS conversations,
       COUNT(*) AS turns
FROM turns
WHERE at >= NOW() - INTERVAL '30 days'
GROUP BY 1, 2
ORDER BY 1 DESC, 4 DESC
LIMIT 100
```

## 8. Pure Conceptual / Semantic Search Within a Filtered Window

```sql
SELECT conversation,
       turn_seq,
       agent,
       at,
       ROUND(semantic_score('how we decided to handle persistent browser handoffs')::numeric, 3) AS score,
       LEFT(text, 280) AS preview
FROM turns
WHERE at >= NOW() - INTERVAL '60 days'
ORDER BY score DESC
LIMIT 12
```

## 9. Pagination (`LIMIT` / `OFFSET`)

```sql
SELECT conversation, agent, started_at, ended_at, turn_count
FROM conversations
ORDER BY ended_at DESC
LIMIT 50 OFFSET 50
```
