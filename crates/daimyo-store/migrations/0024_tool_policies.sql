-- Tool permission policies (§9.4): the `approvals` table gains tool-call
-- approvals beside workflow-step approvals. A tool approval parks one MCP
-- `tools/call` (or harness built-in call) on a person, who resolves it
-- `allow_once`, `allow_session` or `deny`, with an optional note the agent
-- sees on a denial. Unresolved approvals expire after `approvalTimeout`
-- (§9.4); the sweep also cancels the approvals of tasks that ended.
--
-- `kind` tells the two apart: workflow approvals keep their run and step,
-- tool approvals carry the parked call (task, session, mcp server, tool,
-- redacted arguments). Both share the listing, resolution and event paths
-- (§11.4), so the phone's `approvals_list` sees tool approvals too.

ALTER TABLE approvals
    ALTER COLUMN workflow_run_id DROP NOT NULL,
    ALTER COLUMN step_path DROP NOT NULL,
    ADD COLUMN kind text NOT NULL DEFAULT 'workflow',
    ADD COLUMN task_id text,
    ADD COLUMN session_id text,
    ADD COLUMN server text,
    ADD COLUMN tool text,
    ADD COLUMN arguments jsonb,
    ADD COLUMN note text,
    ADD COLUMN scope text,
    ADD CONSTRAINT approvals_kind_shape CHECK (
        (kind = 'workflow' AND workflow_run_id IS NOT NULL AND step_path IS NOT NULL)
        OR (kind = 'tool' AND task_id IS NOT NULL AND tool IS NOT NULL)
    );

COMMENT ON COLUMN approvals.scope IS
    'Set on a tool approval resolved `allow_session`: later calls of the same tool in the same session (or task) are allowed without asking again (§9.4).';

-- The prior `allow_session` resolutions a parked call checks before asking
-- again: by task, and by session across a session's turns.
CREATE INDEX approvals_tool_task_allow_idx ON approvals (task_id, tool)
    WHERE kind = 'tool' AND state = 'resolved' AND scope = 'session';
CREATE INDEX approvals_tool_session_allow_idx ON approvals (session_id, tool)
    WHERE kind = 'tool' AND state = 'resolved' AND scope = 'session';

-- The sweep that expires unresolved tool approvals past their
-- `approvalTimeout`, and the one that cancels the approvals of ended tasks.
CREATE INDEX approvals_tool_expiry_idx ON approvals (expires_at)
    WHERE kind = 'tool' AND state = 'open';
CREATE INDEX approvals_tool_open_task_idx ON approvals (task_id)
    WHERE kind = 'tool' AND state = 'open';
