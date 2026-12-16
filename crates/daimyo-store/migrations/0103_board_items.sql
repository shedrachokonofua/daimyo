ALTER TABLE swarm_items RENAME TO board_items;
ALTER TABLE board_items DROP CONSTRAINT swarm_items_status_check,
 ADD CHECK(status IN ('open','blocked','in_progress','done','failed','canceled')),
 ADD COLUMN input jsonb,
 ADD COLUMN result_schema jsonb,
 ADD COLUMN failure jsonb,
 ADD COLUMN completion jsonb,
 ADD COLUMN max_attempts integer NOT NULL DEFAULT 1 CHECK(max_attempts>0),
 ADD COLUMN attempts integer NOT NULL DEFAULT 0,
 ADD COLUMN owner_run_id text REFERENCES workflow_runs(id),
 ADD COLUMN close_policy text NOT NULL DEFAULT 'abandon' CHECK(close_policy IN ('abandon','cancel')),
 ADD COLUMN cancel_reason text,
 ADD COLUMN steer_pending boolean NOT NULL DEFAULT false;
CREATE INDEX board_leases ON board_items(lease_expires_at) WHERE status='in_progress';
CREATE INDEX board_owner ON board_items(owner_run_id) WHERE owner_run_id IS NOT NULL;
CREATE VIEW swarm_items WITH (security_invoker=true) AS SELECT * FROM board_items;
GRANT SELECT,INSERT,UPDATE,DELETE ON swarm_items TO daimyo_api,daimyo_engine;

UPDATE board_items SET completion=jsonb_build_object('id',id,'version',version,'author',assignee,'outcome',status)
 || CASE WHEN status='done' THEN jsonb_build_object('result',result) ELSE '{}' END
 WHERE status IN ('done','canceled');

CREATE FUNCTION board_settle() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.completion IS NOT NULL THEN
   NEW.completion:=OLD.completion;
   NEW.status:=OLD.status;
   NEW.result:=OLD.result;
   NEW.failure:=OLD.failure;
 ELSIF NEW.status IN ('done','failed','canceled') THEN
   NEW.lease_expires_at:=NULL;
   IF NEW.status='failed' AND NEW.failure IS NULL THEN NEW.failure:=jsonb_build_object('reason','member_reported'); END IF;
   NEW.completion:=jsonb_build_object('id',NEW.id,'version',NEW.version,'author',
       coalesce(nullif(current_setting('app.board_actor',true),''),NEW.assignee,'engine'),'outcome',NEW.status)
     || CASE WHEN NEW.status='done' THEN jsonb_build_object('result',NEW.result)
             WHEN NEW.status='failed' THEN jsonb_build_object('failure',NEW.failure)
             ELSE jsonb_build_object('reason',NEW.cancel_reason) END;
   UPDATE session_job_deliveries d SET state='suppressed',suppressed_reason='board item settled'
     FROM session_jobs j WHERE j.id=d.job_id AND j.result->>'itemId'=NEW.id AND d.state='pending';
   UPDATE workflow_runs r SET needs_advance=true WHERE r.org_id=NEW.org_id AND r.state='running'
     AND EXISTS(SELECT FROM workflow_steps s WHERE s.workflow_run_id=r.id AND s.state='running'
       AND s.step_type IN ('board','await') AND s.input @> jsonb_build_object('any',jsonb_build_array(jsonb_build_object('ids',jsonb_build_array(NEW.id)))));
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER board_settlement BEFORE UPDATE ON board_items FOR EACH ROW EXECUTE FUNCTION board_settle();
