-- Host lifetime is a swarm policy. Graph upgrades do not change it.
ALTER TABLE swarms ADD COLUMN close_on_machine_complete boolean NOT NULL DEFAULT false;
CREATE INDEX swarms_auto_close ON swarms (id) WHERE state='open' AND close_on_machine_complete;
