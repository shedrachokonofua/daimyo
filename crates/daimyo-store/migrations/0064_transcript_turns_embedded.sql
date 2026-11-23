-- Recall (§11c.3): a turn read while the embedder was unreachable is indexed
-- with empty vectors, found by full text alone. A turn never changes, so
-- unlike a memory document nothing would ever index it again: `embedded`
-- marks such a turn, and the indexer gives it vectors in a later round.

BEGIN;

ALTER TABLE transcript_turns ADD COLUMN embedded boolean NOT NULL DEFAULT true;

-- The indexer walks the unembedded turns oldest first.
CREATE INDEX transcript_turns_unembedded_idx ON transcript_turns (indexed_at) WHERE NOT embedded;

COMMIT;
