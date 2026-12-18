-- Declarative external trigger subscriptions of swarm and session machines
-- (INV-TRIG-1): the trigger consumer delivers each matching TRIGGERS-<org>
-- event once per subscription into the machine's inbox.
CREATE TABLE machine_trigger_subscriptions (
    instance_id text NOT NULL REFERENCES machine_instances(id),
    name        text NOT NULL,
    org_id      text NOT NULL,
    subject     text NOT NULL,
    filter      text,
    created_by  text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (instance_id, name)
);

CREATE INDEX machine_trigger_subscriptions_org ON machine_trigger_subscriptions (org_id);
