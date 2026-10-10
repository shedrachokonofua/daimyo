-- Outcomes (§6.4): a task may carry a rubric the engine grades its result
-- against, and every grade is a row.
--
-- `tasks.outcome` is the request as admitted: `{rubric, grader: {project,
-- agent, operation}, maxIterations, iteration}`. `iteration` counts the agent
-- attempts already spent, so a follow-up task knows how many remain.
-- `task_grades` is append-only per task: one row per grader verdict, in
-- iteration order. A grade belongs to the caller's task, the one the API
-- returned, even when a follow-up task produced the attempt.

ALTER TABLE tasks ADD COLUMN outcome jsonb;

CREATE TABLE task_grades (
    org_id      text NOT NULL,
    task_id     text NOT NULL,
    iteration   int NOT NULL,
    passed      bool NOT NULL,
    criteria    jsonb NOT NULL,
    grader_task text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, iteration)
);

CREATE INDEX task_grades_org_idx ON task_grades (org_id, task_id);

ALTER TABLE task_grades ENABLE ROW LEVEL SECURITY;
CREATE POLICY task_grades_org_isolation ON task_grades
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT ON task_grades TO daimyo_api, daimyo_engine;
