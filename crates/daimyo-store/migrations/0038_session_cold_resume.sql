-- Cold-resume telemetry (§15.4, §11a.2).
--
-- `warmed_at` and `warm_trigger` are stamped in the transaction that moves a
-- cold session `hot` — a queued message or `:warm` — and are the start of the
-- `daimyo_session_cold_resume_seconds` observation. The supervisor that
-- launches the resumed pod reads them when it claims the session and clears
-- them once the pod is up, so a pod relaunched while the session stays hot is
-- never a cold resume, and a resume whose launch keeps failing is still
-- measured by the attempt that finally succeeds.
--
-- `workspace_bytes` is the size the saved workspace snapshot printed when the
-- sidecar stored it (§11a.2); the cold-resume histogram's `workspace` label is
-- the low-cardinality bucket of that size, of the journal chain's size when
-- the restore replays a journal instead. Rows saved before this migration
-- keep `NULL`, which buckets as an empty workspace.
BEGIN;
ALTER TABLE sessions ADD COLUMN warmed_at timestamptz;
ALTER TABLE sessions ADD COLUMN warm_trigger text;
ALTER TABLE sessions ADD COLUMN workspace_bytes bigint;
COMMIT;