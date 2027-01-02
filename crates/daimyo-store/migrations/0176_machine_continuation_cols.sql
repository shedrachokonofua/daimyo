-- Explicit continuation lineage and carried budgets on machine_instances (P2).
-- Single-table additive migration to avoid cross-table lock deadlocks.
ALTER TABLE machine_instances
    ADD COLUMN predecessor_id text REFERENCES machine_instances(id),
    ADD COLUMN continued_by text REFERENCES machine_instances(id),
    ADD COLUMN stopped_reason text,
    ADD COLUMN carried_transitions integer NOT NULL DEFAULT 0,
    ADD COLUMN carried_reads bigint NOT NULL DEFAULT 0,
    ADD COLUMN carried_escalations bigint NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX machine_single_successor
    ON machine_instances(predecessor_id) WHERE predecessor_id IS NOT NULL;
