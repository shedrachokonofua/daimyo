-- Short-lived placement receipts. Only the controller (engine role) writes
-- these, never a user-supplied CR status or a launch backend. Old binaries
-- never create a positive receipt. Generation changes invalidate it.
CREATE TABLE agent_egress (
    org_id text NOT NULL,
    agent text NOT NULL,
    generation bigint NOT NULL,
    revisions text[] NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (org_id,agent),
    FOREIGN KEY (org_id,agent) REFERENCES agents(org_id,name) ON DELETE CASCADE
);
ALTER TABLE agent_egress ENABLE ROW LEVEL SECURITY;
CREATE POLICY agent_egress_org ON agent_egress
    USING (org_id = current_setting('app.org_id',true));
GRANT SELECT ON agent_egress TO daimyo_api;
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_egress TO daimyo_engine;

CREATE FUNCTION has_mediated_egress(o text, a text, r text) RETURNS boolean
LANGUAGE sql STABLE AS $$
 SELECT EXISTS (
    SELECT FROM agent_egress e JOIN agents g ON (g.org_id,g.name,g.generation)=(e.org_id,e.agent,e.generation)
    JOIN revisions v ON (v.org_id,v.agent,v.id)=(o,a,r)
    WHERE e.org_id=o AND e.agent=a AND r=ANY(e.revisions)
      AND v.retired_at IS NULL AND e.expires_at>statement_timestamp()
 )
$$;

-- Record the placement at admission on one-shot tasks and session turns.
-- Historical tasks remain unknown. Explicit command pods are conservative.
ALTER TABLE tasks ADD COLUMN egress text CHECK (egress IN ('mediated_egress','unmediated_egress'));
CREATE FUNCTION tag_task_egress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 NEW.egress := CASE WHEN NEW.runtime='molecule' OR has_mediated_egress(NEW.org_id,NEW.agent,NEW.revision)
                   THEN 'mediated_egress' ELSE 'unmediated_egress' END;
 RETURN NEW;
END $$;
CREATE TRIGGER task_egress BEFORE UPDATE OF runtime ON tasks
 FOR EACH ROW EXECUTE FUNCTION tag_task_egress();
