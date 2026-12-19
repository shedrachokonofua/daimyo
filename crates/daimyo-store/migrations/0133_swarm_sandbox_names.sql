-- The swarm-shared sandbox (roadmap #17) takes Daimyo's own name: a swarm
-- declares `sandbox: {class, roles}`, and each member of those roles binds
-- a slot (one container) of the swarm's one pod. Renames 0131/0132's
-- names; no data changes.
ALTER TABLE swarms RENAME COLUMN hands TO sandbox;
ALTER TABLE swarms RENAME COLUMN hands_principal TO sandbox_principal;
ALTER TABLE swarms RENAME COLUMN hands_sandbox TO sandbox_pod;
ALTER TABLE swarms RENAME COLUMN hands_idle_s TO sandbox_idle_s;

ALTER TABLE swarm_hands RENAME TO swarm_sandbox_slots;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_holder TO swarm_sandbox_slots_holder;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_pkey TO swarm_sandbox_slots_pkey;
ALTER INDEX swarm_hands_session_idx RENAME TO swarm_sandbox_slots_session_idx;
ALTER INDEX swarm_hands_held_idx RENAME TO swarm_sandbox_slots_held_idx;
ALTER POLICY swarm_hands_org ON swarm_sandbox_slots RENAME TO swarm_sandbox_slots_org;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_slot_check TO swarm_sandbox_slots_slot_check;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_state_check TO swarm_sandbox_slots_state_check;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_sandbox_id_fkey TO swarm_sandbox_slots_sandbox_id_fkey;
ALTER TABLE swarm_sandbox_slots RENAME CONSTRAINT swarm_hands_swarm_id_fkey TO swarm_sandbox_slots_swarm_id_fkey;
