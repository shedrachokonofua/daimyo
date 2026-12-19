-- Machine approvals (INV-APPROVAL-1): a session or swarm machine's
-- `requestApproval` opens a row in the same `approvals` table Workflows and
-- tool calls use, so one inbox lists it, one resolve path (Cedar
-- `approval::resolve`, allowed decisions, form values) decides it and one
-- audit trail records it. Its end reaches the machine once as an
-- `approvalResolved` inbox item.
--
-- `machine_instance_id` and `machine_key` (the caller's correlation key) say
-- whom to tell; `machine_effect` is the outboxed effect that opened it
-- (`<instance>:<journal seq>:<ordinal>`), so a replayed effect opens
-- nothing twice. While a key is open a repeat keeps it. No foreign key to
-- `machine_instances`: an approval outlives nothing it names, and a missing
-- instance simply hears nothing.

ALTER TABLE approvals
    ADD COLUMN machine_instance_id text,
    ADD COLUMN machine_key text,
    ADD COLUMN machine_effect text,
    DROP CONSTRAINT approvals_kind_shape,
    ADD CONSTRAINT approvals_kind_shape CHECK (
        (kind = 'workflow' AND workflow_run_id IS NOT NULL AND step_path IS NOT NULL)
        OR (kind = 'tool' AND task_id IS NOT NULL AND tool IS NOT NULL)
        OR (kind = 'machine' AND machine_instance_id IS NOT NULL AND machine_key IS NOT NULL)
    );

CREATE UNIQUE INDEX approvals_machine_open_key_idx
    ON approvals (machine_instance_id, machine_key)
    WHERE kind = 'machine' AND state = 'open';

CREATE UNIQUE INDEX approvals_machine_effect_idx
    ON approvals (machine_instance_id, machine_effect)
    WHERE kind = 'machine' AND machine_effect IS NOT NULL;

-- The sweep: overdue approvals, and the ones whose machine stopped.
CREATE INDEX approvals_machine_open_idx
    ON approvals (machine_instance_id, expires_at)
    WHERE kind = 'machine' AND state = 'open';

COMMENT ON COLUMN approvals.machine_key IS
    'A machine approval''s correlation key: the name of the approvalResolved item its end delivers.';
