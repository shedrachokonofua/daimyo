-- Replace the full-table `outbox_org_id_idx` (added in 0068) with a tiny
-- partial index covering only workflow and approval subjects. `outbox` stores
-- millions of audit and task rows; restricting the index keeps MCP SEP-3415
-- `workflow.events` and `approval.events` queries sub-millisecond with
-- negligible write overhead.

DROP INDEX IF EXISTS outbox_org_id_idx;

CREATE INDEX IF NOT EXISTS outbox_mcp_events_idx
    ON outbox (org_id, subject text_pattern_ops, id)
    WHERE split_part(subject, '.', 3) IN ('workflows', 'approvals');
