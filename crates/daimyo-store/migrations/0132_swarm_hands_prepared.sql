-- Swarm hands (roadmap #17) meet session workspaces (#42): a slot bound to
-- a member is `prepared` once the member's mounts are materialized in its
-- container; calls wait for it. Every bind starts unprepared.
ALTER TABLE swarm_hands ADD COLUMN prepared boolean NOT NULL DEFAULT false;
