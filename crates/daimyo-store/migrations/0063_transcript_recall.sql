-- Recall (§11c.3): what was said in past conversations, searchable by the
-- person who had them. A finished turn of an agent that mounts a memory
-- store is cut into chunks here, each with the turn's time, the way a memory
-- document is cut into `memory_chunks`.
--
-- `transcript_turns` is the indexer's ledger: one row per turn it has read,
-- chunks or none, so a turn is read once. `owner` is the principal the
-- conversation belongs to (a session's owner, or whoever started a task
-- outside a session), `conversation` the session id or, outside a session,
-- the task id.

BEGIN;

CREATE TABLE transcript_turns (
    org_id     text NOT NULL,
    task_id    text PRIMARY KEY,
    chunks     integer NOT NULL,
    indexed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE transcript_chunks (
    org_id       text NOT NULL,
    project      text NOT NULL,
    agent        text NOT NULL,
    owner        text NOT NULL,
    kind         text NOT NULL,
    conversation text NOT NULL,
    task_id      text NOT NULL,
    at           timestamptz NOT NULL,
    chunk        integer NOT NULL,
    content      text NOT NULL,
    embedding    real[] NOT NULL DEFAULT '{}',
    tsv          tsvector GENERATED ALWAYS AS (to_tsvector('english', content)) STORED,
    PRIMARY KEY (task_id, chunk)
);

ALTER TABLE transcript_turns ENABLE ROW LEVEL SECURITY;
ALTER TABLE transcript_chunks ENABLE ROW LEVEL SECURITY;

CREATE POLICY transcript_turns_org_isolation ON transcript_turns
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY transcript_chunks_org_isolation ON transcript_chunks
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON transcript_turns TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON transcript_chunks TO daimyo_api, daimyo_engine;

-- A search reads one person's chunks, newest first within a time window.
CREATE INDEX transcript_chunks_owner_idx ON transcript_chunks (org_id, owner, at DESC);
CREATE INDEX transcript_chunks_tsv_idx ON transcript_chunks USING gin (tsv);
-- The indexer walks finished turns oldest first.
CREATE INDEX tasks_ended_idx ON tasks (ended_at) WHERE ended_at IS NOT NULL;

COMMIT;
