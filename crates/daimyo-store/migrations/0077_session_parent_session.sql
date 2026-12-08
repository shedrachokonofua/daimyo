-- Record the spawning parent session when a session is created by a workload
-- (SPEC-0005 Stage 0), while session `owner` always stores the top-of-call-chain
-- human or service principal.
BEGIN;

ALTER TABLE sessions
    ADD COLUMN parent_session text REFERENCES sessions(id);

CREATE INDEX sessions_parent_session_idx
    ON sessions (parent_session)
    WHERE parent_session IS NOT NULL;

COMMIT;
