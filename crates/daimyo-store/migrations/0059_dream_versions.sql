-- What applying a dream wrote, so the apply can be undone as one (§11c.3):
-- [{"path", "before": <the version it replaced, or null>, "after": <the
-- version it wrote>}]. A dream also gains the states `reverting` and
-- `reverted`; `state` is free text, so nothing else changes.
ALTER TABLE memory_dreams ADD COLUMN versions jsonb NOT NULL DEFAULT '[]'::jsonb;
