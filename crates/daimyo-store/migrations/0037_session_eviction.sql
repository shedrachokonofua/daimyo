-- Session LRU eviction (§11a.2, §11a.5).
--
-- `evict_requested_at` is set by hot-slot admission when, at the org's
-- concurrent-hot-session limit, this idle hot session is the
-- least-recently-used victim chosen to make room for a new or resumed
-- session. The stamp is the transitional mark: a stamped session no longer
-- counts toward the limit, so a second admission at the limit picks a
-- different victim, and the session's supervisor (which polls the row it
-- already reloads each loop) sees the stamp and takes the session cold
-- through the ordinary go-cold path — snapshot, pod deletion, grant
-- revocation, transcript and checkpoint kept. The stamp is cleared when
-- the session leaves `hot`, and a session cannot be chosen twice.
BEGIN;
ALTER TABLE sessions ADD COLUMN evict_requested_at timestamptz;
CREATE INDEX sessions_org_lru_idx ON sessions (org_id, last_activity_at) WHERE state = 'hot';
COMMIT;
