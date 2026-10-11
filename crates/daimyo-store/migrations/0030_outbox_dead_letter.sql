-- Outbox dead letters (§12.2). A row whose failure no retry can fix (an invalid
-- subject, an oversized message, a payload that is not a CloudEvent) is marked
-- dead on its first failed attempt: `dead_at` is set, `last_error` keeps why,
-- and the publisher never retries it. Transient failures keep retrying.
ALTER TABLE outbox
    ADD COLUMN dead_at timestamptz;

-- The publisher's due-row index leaves dead rows out, like published ones.
DROP INDEX outbox_unpublished_idx;
CREATE INDEX outbox_unpublished_idx ON outbox (id, next_attempt_at)
    WHERE published_at IS NULL AND dead_at IS NULL;
