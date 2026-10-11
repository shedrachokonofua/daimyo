-- Revocable attestations and attestation source (campaign 2 I-D3).
--
-- `source` says where a row came from: `kit` when the post carried a full
-- conformance report (the kit's `Report`: `checks`, `kit_version`, `contract`),
-- `manual` otherwise. Rows recorded before this migration are classified by
-- their stored report.
--
-- A revoked row keeps its report and records when, by whom and why it was
-- revoked. The gate reads only unrevoked passing rows.
BEGIN;
ALTER TABLE attestations ADD COLUMN source text NOT NULL DEFAULT 'manual'
    CHECK (source IN ('kit', 'manual'));
UPDATE attestations SET source = 'kit'
WHERE jsonb_typeof(report -> 'checks') = 'array'
  AND jsonb_typeof(report -> 'kit_version') = 'string'
  AND jsonb_typeof(report -> 'contract') = 'string';
ALTER TABLE attestations ADD COLUMN revoked_at timestamptz;
ALTER TABLE attestations ADD COLUMN revoked_by text;
ALTER TABLE attestations ADD COLUMN revocation_reason text;
ALTER TABLE attestations ADD CONSTRAINT attestations_revocation_complete CHECK (
    (revoked_at IS NULL AND revoked_by IS NULL AND revocation_reason IS NULL)
    OR (revoked_at IS NOT NULL AND revoked_by IS NOT NULL AND revocation_reason IS NOT NULL)
);
COMMIT;
