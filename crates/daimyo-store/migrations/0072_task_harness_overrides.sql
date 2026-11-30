-- Bounded per-task harness overrides (`model`, `reasoning_effort`) admitted
-- against the pinned revision's model grants and harness capabilities.
ALTER TABLE tasks
    ADD COLUMN model TEXT,
    ADD COLUMN reasoning_effort TEXT;
