-- no-transaction
-- Covering index for listing an agent's revisions in numeric order without
-- fetching TOASTed `compiled` or `conditions` jsonb blobs from the heap.
CREATE INDEX CONCURRENTLY IF NOT EXISTS revisions_agent_order_idx
    ON revisions (org_id, agent, revision_number(id) DESC, id DESC)
    INCLUDE (content_hash, ready, created_at, retired_at);
