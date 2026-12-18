-- Session machine context policies (D9): a turn may start from an empty
-- conversation (`isolated`) or from a bounded digest of the conversation
-- before it (`compact`). The session remembers the turn its conversation
-- now starts at, so a later relaunch does not bring the earlier one back.
ALTER TABLE tasks
    ADD COLUMN context_policy text CHECK (context_policy IN ('compact', 'isolated'));
ALTER TABLE sessions
    ADD COLUMN context_floor integer,
    ADD COLUMN context_digest jsonb;
