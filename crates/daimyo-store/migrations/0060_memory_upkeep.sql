-- Upkeep settings of a memory store (§11c.3): what the engine does to keep
-- the store with nobody asking, such as the daily dream of each namespace.
-- A store holds only what it sets itself; `{}` takes the server's
-- `[memory.upkeep]` defaults, so every store that exists is kept from the
-- release that adds this on.
ALTER TABLE memory_stores ADD COLUMN upkeep jsonb NOT NULL DEFAULT '{}'::jsonb;
