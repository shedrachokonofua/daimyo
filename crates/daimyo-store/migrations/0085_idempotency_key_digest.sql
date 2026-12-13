-- Store SHA-256 key_digest on idempotency_keys for read-only admission lookup
-- (`GET /v1/orgs/{org}/admissions/{key_digest}?scope={scope}`, §8.1, §8.3).

ALTER TABLE idempotency_keys
    ADD COLUMN key_digest TEXT;

-- Backfill pre-migration rows so admission lookup finds older admissions.
UPDATE idempotency_keys
SET key_digest = encode(sha256(convert_to(key, 'UTF8')), 'hex')
WHERE key_digest IS NULL;

CREATE INDEX idx_idempotency_keys_digest_lookup
    ON idempotency_keys (org_id, scope, principal, key_digest)
    WHERE key_digest IS NOT NULL;
