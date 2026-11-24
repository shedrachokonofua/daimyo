-- Recall's queue (§11c.3). The indexer found the turns it owed by asking,
-- every round, which finished tasks of memory-mounting agents the ledger
-- lacks: an anti-join over every such task. On a database of 26,000 of them
-- that took 4.7 seconds with nothing owed, every 30 seconds, and grew with
-- every task. A task now enters `transcript_queue` when it succeeds, by a
-- trigger, so every path that finishes or files a task is covered, and the
-- indexer reads the queue.

BEGIN;

CREATE TABLE transcript_queue (
    task_id   text PRIMARY KEY REFERENCES tasks (id) ON DELETE CASCADE,
    org_id    text NOT NULL,
    queued_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE transcript_queue ENABLE ROW LEVEL SECURITY;
CREATE POLICY transcript_queue_org_isolation ON transcript_queue
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON transcript_queue TO daimyo_api, daimyo_engine;

-- The indexer reads the queue oldest first.
CREATE INDEX transcript_queue_order_idx ON transcript_queue (queued_at, task_id);

-- Runs as the table's owner: whatever role and org setting finished the
-- task, queuing its turn must not be what fails the task's own write.
CREATE FUNCTION queue_transcript() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $$
BEGIN
    INSERT INTO transcript_queue (task_id, org_id)
    VALUES (NEW.id, NEW.org_id)
    ON CONFLICT (task_id) DO NOTHING;
    RETURN NULL;
END
$$;

-- A filed turn (`sessions:import`) is inserted already succeeded.
CREATE TRIGGER tasks_recall_insert AFTER INSERT ON tasks
FOR EACH ROW WHEN (NEW.state = 'succeeded')
EXECUTE FUNCTION queue_transcript();

CREATE TRIGGER tasks_recall_update AFTER UPDATE ON tasks
FOR EACH ROW WHEN (
    NEW.state = 'succeeded'
    AND (OLD.state IS DISTINCT FROM NEW.state OR OLD.ended_at IS DISTINCT FROM NEW.ended_at)
)
EXECUTE FUNCTION queue_transcript();

-- Nothing is queued here. What the old query would still have found, the
-- indexer queues when it starts (`transcripts::queue_backlog`); done here,
-- that query's seconds would be spent holding the lock the triggers above
-- took on `tasks`, with every write of a task waiting behind it.

-- 0063's index for the old query's walk of finished tasks.
DROP INDEX tasks_ended_idx;

COMMIT;
