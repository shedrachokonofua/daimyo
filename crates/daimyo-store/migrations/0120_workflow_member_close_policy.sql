-- What a swarm closing does to a workflow member's running runs (#12):
-- `abandon` (the default, and what closing always did) lets them finish
-- and record their outcome on their items; `cancel` has the dispatcher
-- cancel them. An explicit item cancel cancels the item's run either way.
-- Decided by daimyo-kernel `member::cancels_run` (INV-BOARD-8).
ALTER TABLE swarm_workflow_members
    ADD COLUMN on_parent_close text NOT NULL DEFAULT 'abandon'
        CHECK (on_parent_close IN ('abandon', 'cancel'));
