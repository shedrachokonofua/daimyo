-- Polymorphic swarm members (roadmap #12): a workflow may be a swarm
-- member. Board items assigned to it start a run; the run's end settles
-- the item; canceling the item cancels the run.
CREATE TABLE swarm_workflow_members (
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    project     text NOT NULL,
    alias       text NOT NULL,
    workflow    text NOT NULL,
    principal   jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (swarm_id, alias)
);
ALTER TABLE swarm_workflow_members ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_workflow_members_org ON swarm_workflow_members
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_workflow_members TO daimyo_api, daimyo_engine;

ALTER TABLE board_items ADD COLUMN member_run_id text REFERENCES workflow_runs(id);
CREATE INDEX board_member_run ON board_items (member_run_id) WHERE member_run_id IS NOT NULL;
CREATE INDEX board_member_dispatch ON board_items (swarm_id, assignee)
    WHERE status = 'open' AND member_run_id IS NULL;
CREATE OR REPLACE VIEW swarm_items WITH (security_invoker=true) AS SELECT * FROM board_items;

-- A member run's end settles its item, in the run's own transaction.
CREATE FUNCTION board_member_run_settle() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.state IN ('succeeded','failed','canceled','timed_out') AND OLD.state IS DISTINCT FROM NEW.state THEN
   PERFORM set_config('app.board_actor', 'workflow:' || NEW.id, true);
   UPDATE board_items SET
       status = CASE NEW.state WHEN 'succeeded' THEN 'done'
                               WHEN 'canceled' THEN 'canceled' ELSE 'failed' END,
       result = CASE WHEN NEW.state = 'succeeded' THEN NEW.output ELSE result END,
       failure = CASE WHEN NEW.state IN ('failed','timed_out')
                      THEN jsonb_build_object('reason', 'run_' || NEW.state, 'runId', NEW.id,
                                              'detail', NEW.failure) END,
       cancel_reason = CASE WHEN NEW.state = 'canceled' THEN coalesce(cancel_reason, 'run canceled') END,
       version = version + 1, updated_at = now()
     WHERE member_run_id = NEW.id AND completion IS NULL;
   PERFORM set_config('app.board_actor', '', true);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER board_member_run_settlement AFTER UPDATE OF state ON workflow_runs
    FOR EACH ROW EXECUTE FUNCTION board_member_run_settle();
