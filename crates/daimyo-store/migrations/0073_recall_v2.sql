-- Recall v2 and document origin tracking (Bitter-Lesson L0/L1/L2 memory).
--
-- `transcript_tool_calls` indexes structured tool invocations and scrubbed
-- summaries per finished turn, isolated by org RLS and queried within the
-- caller's authorized recall circle.
--
-- `memory_documents.origin` distinguishes user-authored documents (`user`)
-- from system/agent-derived documents (`derived`) so automated upkeep never
-- silently clobbers user-owned files.

BEGIN;

-- `pg_trgm` is a trusted standard Postgres extension (no superuser needed).
-- Trigram GIN indexes accelerate substring ILIKE and fuzzy `word_similarity`
-- queries (IDs, URLs, error codes, filenames, tool names) alongside FTS and pgvector.
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE transcript_tool_calls (
    org_id         text NOT NULL,
    project        text NOT NULL,
    agent          text NOT NULL,
    owner          text NOT NULL,
    kind           text NOT NULL,
    conversation   text NOT NULL,
    task_id        text NOT NULL,
    turn_seq       integer NOT NULL,
    call_index     integer NOT NULL,
    at             timestamptz NOT NULL,
    tool_name      text NOT NULL,
    ok             boolean NOT NULL,
    args_summary   text NOT NULL,
    result_summary text NOT NULL,
    tsv            tsvector GENERATED ALWAYS AS (
                       to_tsvector('english', tool_name || ' ' || args_summary || ' ' || result_summary)
                   ) STORED,
    PRIMARY KEY (task_id, call_index)
);

ALTER TABLE transcript_tool_calls ENABLE ROW LEVEL SECURITY;

CREATE POLICY transcript_tool_calls_org_isolation ON transcript_tool_calls
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON transcript_tool_calls TO daimyo_api, daimyo_engine;

CREATE INDEX transcript_tool_calls_owner_at_idx
    ON transcript_tool_calls (org_id, owner, at DESC);
CREATE INDEX transcript_tool_calls_conv_turn_idx
    ON transcript_tool_calls (org_id, owner, conversation, turn_seq);
CREATE INDEX transcript_tool_calls_tool_idx
    ON transcript_tool_calls (org_id, owner, tool_name, at DESC);
CREATE INDEX transcript_tool_calls_tsv_idx
    ON transcript_tool_calls USING gin (tsv);
CREATE INDEX transcript_tool_calls_tool_trgm_idx
    ON transcript_tool_calls USING gin (tool_name gin_trgm_ops);
CREATE INDEX transcript_tool_calls_args_trgm_idx
    ON transcript_tool_calls USING gin (args_summary gin_trgm_ops);
CREATE INDEX transcript_tool_calls_result_trgm_idx
    ON transcript_tool_calls USING gin (result_summary gin_trgm_ops);
CREATE INDEX transcript_chunks_content_trgm_idx
    ON transcript_chunks USING gin (content gin_trgm_ops);

ALTER TABLE memory_documents
    ADD COLUMN origin text NOT NULL DEFAULT 'derived' CHECK (origin IN ('user', 'derived'));

COMMIT;
