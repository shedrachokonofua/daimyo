-- Outbox retry state (§12.2, D17). A row whose publish fails records the
-- attempt and waits out an exponential backoff instead of blocking every row
-- behind it. `next_attempt_at` is NULL until the first failure, so a fresh
-- row is due at once. Rows are never dropped: an unroutable row keeps
-- retrying until it publishes or an operator marks it published.
ALTER TABLE outbox
    ADD COLUMN attempts        integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error      text,
    ADD COLUMN next_attempt_at timestamptz;

-- The publisher reads due rows in id order; carrying `next_attempt_at` in the
-- index lets it skip rows still backing off without visiting the heap.
DROP INDEX outbox_unpublished_idx;
CREATE INDEX outbox_unpublished_idx ON outbox (id, next_attempt_at) WHERE published_at IS NULL;
