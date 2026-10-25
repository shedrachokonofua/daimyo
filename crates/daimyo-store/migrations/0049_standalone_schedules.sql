-- Standalone Schedule resources share the agent schedule identity.
--
-- `source = spec` is a nested Agent/Workflow schedule. `source = resource`
-- is a Schedule CR stored as kind = agent, owner = <target agent>. The CEL
-- `input` column stays for nested schedules; resource input is JSON and is
-- never compiled. Old replicas remain schema-compatible: every new column
-- has a default that keeps an existing row a spec row. There is no foreign
-- key to agents, so deleting a target does not cascade-delete a schedule.

ALTER TABLE schedules
    ADD COLUMN source TEXT NOT NULL DEFAULT 'spec'
        CHECK (source IN ('spec', 'resource')),
    ADD COLUMN input_json JSONB,
    ADD COLUMN resource_uid TEXT,
    ADD COLUMN target_ready BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE schedules ADD CONSTRAINT schedules_resource_shape CHECK (
    (source = 'spec' AND resource_uid IS NULL AND input_json IS NULL)
    OR
    (source = 'resource' AND kind = 'agent' AND resource_uid IS NOT NULL
     AND operation IS NOT NULL AND input IS NULL
     AND input_json IS NOT NULL AND jsonb_typeof(input_json) = 'object')
);

-- A Schedule CR name is unique in its org, across target agents.
CREATE UNIQUE INDEX schedules_resource_name
    ON schedules (org_id, name) WHERE source = 'resource';
