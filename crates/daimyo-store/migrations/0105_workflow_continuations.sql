ALTER TABLE workflow_runs
 ADD COLUMN successor_run_id text UNIQUE REFERENCES workflow_runs(id),
 ADD COLUMN continuation_depth integer NOT NULL DEFAULT 0,
 ADD COLUMN continuation_history jsonb;
ALTER TABLE workflow_signals ADD COLUMN receipt_run_id text;
UPDATE workflow_signals SET receipt_run_id=run_id;
ALTER TABLE workflow_signals ALTER COLUMN receipt_run_id SET NOT NULL;

-- Read handles at the same snapshot as the run. Closed requests remain in history.
CREATE FUNCTION workflow_handles(owner_id text) RETURNS jsonb LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object(
  'children',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'runId',id,'policy',parent_close_policy) ORDER BY id)
   FROM workflow_runs WHERE parent_run_id=owner_id AND state IN ('pending','running')),'[]'::jsonb),
  'boardItems',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'itemId',id,'swarm',swarm_id,'policy',close_policy) ORDER BY id)
   FROM board_items WHERE owner_run_id=owner_id AND completion IS NULL),'[]'::jsonb),
  'approvals',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'approvalId',id,'policy','cancel') ORDER BY id)
   FROM approvals WHERE workflow_run_id=owner_id AND state='open'),'[]'::jsonb))
$$;
