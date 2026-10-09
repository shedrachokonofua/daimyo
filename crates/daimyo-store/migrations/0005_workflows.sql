-- Workflows, human tasks, durable timers and event waits (§11, W2).
--
-- `workflows` mirrors the Workflow CR with its generation, like `agents`.
-- `workflow_runs` pins the generation it started with (§11). `workflow_steps`
-- records every step attempt under its step path (e.g. `triage[3].review`).
-- `human_tasks` are resolved through the API (§11.4). `timers` and
-- `event_waits` are the durable waits the engine and trigger consumer drain.

BEGIN;

CREATE TABLE workflows (
    org_id     text NOT NULL,
    project    text NOT NULL,
    name       text NOT NULL,
    spec       jsonb NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);

-- Cedar policy text mirrored from Policy CRs; the engine builds one
-- Authorizer per org from these rows.
CREATE TABLE policies (
    org_id     text NOT NULL,
    name       text NOT NULL,
    project    text,
    text       text NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);

CREATE TABLE workflow_runs (
    id          text PRIMARY KEY,
    org_id      text NOT NULL,
    project     text NOT NULL,
    workflow    text NOT NULL,
    generation  bigint NOT NULL,
    input       jsonb NOT NULL,
    state       text NOT NULL,
    failure     text,
    output      jsonb,
    deadline    timestamptz,
    trigger     jsonb NOT NULL,
    principal   text NOT NULL,
    act         jsonb,
    needs_advance boolean NOT NULL DEFAULT true,
    lease_owner text,
    lease_expires_at timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    ended_at    timestamptz
);

-- The advance loop claims runs that need work.
CREATE INDEX workflow_runs_needs_advance_idx ON workflow_runs (needs_advance, id)
    WHERE needs_advance;
-- Run listings filter by workflow.
CREATE INDEX workflow_runs_lookup_idx ON workflow_runs (org_id, project, workflow, id DESC);

CREATE TABLE workflow_steps (
    workflow_run_id text NOT NULL,
    org_id          text NOT NULL,
    step_path       text NOT NULL,
    step_id         text NOT NULL,
    step_type       text NOT NULL,
    state           text NOT NULL,
    attempt         int NOT NULL DEFAULT 1,
    input           jsonb,
    output          jsonb,
    error           text,
    run_id          text,
    human_task_id   text,
    timer_id        text,
    started_at      timestamptz NOT NULL DEFAULT now(),
    ended_at        timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_run_id, step_path, attempt)
);

CREATE INDEX workflow_steps_run_idx ON workflow_steps (workflow_run_id, step_path);

CREATE TABLE human_tasks (
    id              text PRIMARY KEY,
    org_id          text NOT NULL,
    project         text NOT NULL,
    workflow_run_id text NOT NULL,
    step_path       text NOT NULL,
    title           text NOT NULL,
    description     text,
    assignees       text[] NOT NULL DEFAULT '{}',
    form            jsonb NOT NULL DEFAULT '{}'::jsonb,
    decisions       text[] NOT NULL DEFAULT '{}',
    state           text NOT NULL,
    decision        text,
    values          jsonb,
    resolved_by     text,
    expires_at      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    resolved_at     timestamptz
);

-- Task listings filter by assignee and state; resolution looks up open tasks.
CREATE INDEX human_tasks_assignee_idx ON human_tasks USING gin (assignees)
    WHERE state = 'open';
CREATE INDEX human_tasks_run_idx ON human_tasks (workflow_run_id, step_path)
    WHERE state = 'open';

CREATE TABLE timers (
    id         text PRIMARY KEY,
    org_id     text NOT NULL,
    due_at     timestamptz NOT NULL,
    kind       text NOT NULL,
    target_id  text NOT NULL,
    fired_at   timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- The timer loop scans for due timers.
CREATE INDEX timers_due_idx ON timers (due_at) WHERE fired_at IS NULL;

CREATE TABLE event_waits (
    id              text PRIMARY KEY,
    org_id          text NOT NULL,
    subject         text NOT NULL,
    filter          text,
    workflow_run_id text NOT NULL,
    step_path       text NOT NULL,
    deadline        timestamptz,
    matched_at      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- The trigger consumer matches open waits by subject.
CREATE INDEX event_waits_subject_idx ON event_waits (subject)
    WHERE matched_at IS NULL;

ALTER TABLE workflows ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflows_org_isolation ON workflows
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE workflow_runs ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_runs_org_isolation ON workflow_runs
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE workflow_steps ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_steps_org_isolation ON workflow_steps
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE human_tasks ENABLE ROW LEVEL SECURITY;
CREATE POLICY human_tasks_org_isolation ON human_tasks
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE timers ENABLE ROW LEVEL SECURITY;
CREATE POLICY timers_org_isolation ON timers
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE event_waits ENABLE ROW LEVEL SECURITY;
CREATE POLICY event_waits_org_isolation ON event_waits
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE policies ENABLE ROW LEVEL SECURITY;
CREATE POLICY policies_org_isolation ON policies
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON workflows, policies, workflow_runs, workflow_steps, human_tasks, timers, event_waits TO daimyo_api, daimyo_engine;

COMMIT;
