-- What a run of the memory agents over a namespace is (§11c.3): a `dream`
-- rewrites its documents, an `observation` reads the conversations since the
-- last run and appends what they add to its journal. Both are recorded here
-- and are started, applied and reverted the same way.
ALTER TABLE memory_dreams ADD COLUMN kind text NOT NULL DEFAULT 'dream';
