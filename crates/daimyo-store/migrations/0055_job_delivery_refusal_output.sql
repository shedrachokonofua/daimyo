-- Reversible delivery refusal and durable retained output (§11a.9).
--
-- A refused completion is retained but is neither claimable nor busy. Only an
-- explicit engine retry returns it to pending; lifecycle and output reports do
-- not revive it. The refusal reason is recorded on the delivery and copied to
-- the job snapshot's delivery_error so list/get explain the refusal.
--
-- A job also retains its latest bounded output tail. Reports replace it only
-- with a window whose base and end do not move backwards.

BEGIN;

ALTER TABLE session_job_deliveries
    ADD COLUMN refused_reason text,
    ADD COLUMN refused_at timestamptz;

ALTER TABLE session_jobs
    ADD COLUMN output_base_cursor bigint,
    ADD COLUMN output_text text,
    ADD COLUMN output_eof boolean NOT NULL DEFAULT false;

COMMIT;
