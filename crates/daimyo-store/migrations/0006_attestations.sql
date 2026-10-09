-- Conformance attestations (M5, F3).
--
-- One row records that the conformance kit checked an agent image: the image
-- digest it ran, the contract it checked, whether every check passed, the kit
-- version that ran, the principal that posted the report, and the report
-- itself. The controller gates `Ready` on a passing row for
-- (image digest, contract) when `requireAttestations` is true.

BEGIN;

CREATE TABLE attestations (
    id           text PRIMARY KEY,
    org_id       text NOT NULL,
    image_digest text NOT NULL,
    contract     text NOT NULL,
    result       text NOT NULL,
    kit_version  text NOT NULL,
    principal    text NOT NULL,
    report       jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- The controller's gate looks up a passing row for (digest, contract).
CREATE INDEX attestations_lookup_idx ON attestations (org_id, image_digest, contract, created_at DESC);
-- The listing route filters by image.
CREATE INDEX attestations_image_idx ON attestations (org_id, image_digest, created_at DESC);

ALTER TABLE attestations ENABLE ROW LEVEL SECURITY;
CREATE POLICY attestations_org_isolation ON attestations
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON attestations TO daimyo_api, daimyo_engine;

COMMIT;
