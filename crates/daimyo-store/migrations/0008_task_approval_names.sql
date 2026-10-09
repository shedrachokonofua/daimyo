-- Renames the two core nouns before first production use: a "run" (one agent
-- execution) is now a "task", and a "human task" is now an "approval".
-- Workflow runs keep their name. Row types, grants and RLS settings follow
-- the renamed tables; indexes and policies are renamed to match.

ALTER TABLE runs RENAME TO tasks;
ALTER INDEX runs_pkey RENAME TO tasks_pkey;
ALTER INDEX runs_org_state_idx RENAME TO tasks_org_state_idx;
ALTER INDEX runs_lookup_idx RENAME TO tasks_lookup_idx;
ALTER INDEX runs_lease_idx RENAME TO tasks_lease_idx;
ALTER INDEX runs_session_created_idx RENAME TO tasks_session_created_idx;
ALTER POLICY runs_org_isolation ON tasks RENAME TO tasks_org_isolation;

ALTER TABLE run_events RENAME TO task_events;
ALTER TABLE task_events RENAME COLUMN run_id TO task_id;
ALTER INDEX run_events_pkey RENAME TO task_events_pkey;
ALTER POLICY run_events_org_isolation ON task_events RENAME TO task_events_org_isolation;

ALTER TABLE grants_issued RENAME COLUMN run_id TO task_id;
ALTER INDEX grants_issued_run_idx RENAME TO grants_issued_task_idx;

ALTER TABLE ledger RENAME COLUMN run_id TO task_id;

ALTER TABLE workflow_steps RENAME COLUMN run_id TO task_id;
ALTER TABLE workflow_steps RENAME COLUMN human_task_id TO approval_id;

ALTER TABLE human_tasks RENAME TO approvals;
ALTER INDEX human_tasks_pkey RENAME TO approvals_pkey;
ALTER INDEX human_tasks_assignee_idx RENAME TO approvals_assignee_idx;
ALTER INDEX human_tasks_run_idx RENAME TO approvals_workflow_run_idx;
ALTER POLICY human_tasks_org_isolation ON approvals RENAME TO approvals_org_isolation;
