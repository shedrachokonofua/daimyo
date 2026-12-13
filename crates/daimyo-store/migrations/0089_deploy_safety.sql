-- Deploy-safety follow-up (keeps already-pushed 0085 and 0088 immutable):
-- 1. Drop unused idx_tasks_mode originally added in 0088.
-- 2. Backfill any NULL swarms.ttl_s / swarms.expires_at to documented non-null
--    sentinels (ttl_s = 0, expires_at = '9999-12-31T23:59:59Z') so pre-deploy
--    replicas decoding non-null columns never fail during rolling deploy or rollback.

DROP INDEX IF EXISTS idx_tasks_mode;

UPDATE swarms
   SET ttl_s = COALESCE(ttl_s, 0),
       expires_at = COALESCE(expires_at, '9999-12-31T23:59:59Z'::timestamptz)
 WHERE ttl_s IS NULL OR expires_at IS NULL;
