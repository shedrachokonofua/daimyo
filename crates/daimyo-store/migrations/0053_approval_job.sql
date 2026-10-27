-- A tool approval opened by a background job keeps the live job that asked
-- (§11a.9, §9.4). Both columns are null for a foreground call and for every
-- workflow approval. The job id is the session job row, never a caller-supplied
-- origin task. The approval stays open after that origin turn ends and is
-- canceled when the job stops, closes, or is lost.

ALTER TABLE approvals
    ADD COLUMN job_id text REFERENCES session_jobs(id),
    ADD COLUMN job_generation text;

COMMENT ON COLUMN approvals.job_id IS
    'Session job that opened this tool approval. Null for a foreground call.';
COMMENT ON COLUMN approvals.job_generation IS
    'Runtime generation of job_id. Null when job_id is null.';

CREATE INDEX approvals_tool_open_job_idx ON approvals (job_id)
    WHERE kind = 'tool' AND state = 'open' AND job_id IS NOT NULL;
