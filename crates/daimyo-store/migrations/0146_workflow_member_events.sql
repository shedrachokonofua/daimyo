-- Workflow settlement can originate in SQL alone. Keep publication in the
-- settling transaction, before the deferred group barrier (0125). No backfill.
-- Match chrono's UTC RFC3339 precision, including zero and whole milliseconds.
CREATE FUNCTION board_event_time(t timestamptz) RETURNS text
LANGUAGE sql STABLE STRICT AS $$
  SELECT to_char(t AT TIME ZONE 'UTC', CASE
    WHEN extract(microseconds FROM t)::int % 1000000 = 0 THEN 'YYYY-MM-DD"T"HH24:MI:SS"Z"'
    WHEN extract(microseconds FROM t)::int % 1000 = 0 THEN 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'
    ELSE 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"' END)
$$;

-- The CloudEvent id is a ULID. Encode 48 bits of Unix milliseconds
-- and 80 random bits in Crockford base32.
CREATE FUNCTION board_event_id() RETURNS text LANGUAGE sql VOLATILE AS $$
  WITH random_hex AS MATERIALIZED (
    SELECT replace(gen_random_uuid()::text, '-', '') AS hex
  ), bits AS MATERIALIZED (
    -- Skip the UUID version and variant fields.
    SELECT B'00' || floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint::bit(48)
      || ('x' || left(hex,12) || right(hex,8))::bit(80) AS v FROM random_hex
  )
  SELECT string_agg(substr('0123456789ABCDEFGHJKMNPQRSTVWXYZ',
    substring(v FROM i FOR 5)::int + 1, 1), '' ORDER BY i)
  FROM bits, generate_series(1,126,5) AS i
$$;

-- SwarmItemView and Dependencies::resolve. Walk only unsettled edges,
-- cutting off at terminal predecessors. UNION also bounds cyclic input.
CREATE FUNCTION board_member_item_view(b board_items) RETURNS jsonb LANGUAGE sql STABLE AS $$
  WITH RECURSIVE deps(id) AS (
    SELECT unnest(b.blocked_by)
    UNION
    SELECT unnest(p.blocked_by) FROM deps d JOIN board_items p ON p.id=d.id
     WHERE p.swarm_id=b.swarm_id AND p.status NOT IN ('done','failed','canceled')
  ), causes AS (
    SELECT p.id FROM deps d JOIN board_items p ON p.id=d.id
    WHERE p.swarm_id=b.swarm_id AND p.status IN ('failed','canceled')
    ORDER BY p.id COLLATE "C" LIMIT 32
  )
  SELECT jsonb_strip_nulls(jsonb_build_object(
    'id', b.id, 'swarmId', b.swarm_id, 'title', b.title, 'description', b.description,
    'status', b.status, 'assignee', b.assignee, 'key', b.item_key, 'group', b.item_group,
    'leaseExpiresAt', board_event_time(b.lease_expires_at), 'createdBy', b.created_by,
    'blockedBy', b.blocked_by, 'wakeOnUnblock', b.wake_on_unblock,
    'dependencyState', CASE WHEN EXISTS (SELECT FROM causes) THEN 'impossible'
      WHEN EXISTS (SELECT FROM unnest(b.blocked_by) a(id) WHERE NOT EXISTS
        (SELECT FROM board_items p WHERE p.id=a.id AND p.swarm_id=b.swarm_id AND p.status='done'))
      THEN 'waiting' ELSE 'ready' END,
    'unsatisfiedBy', ARRAY(SELECT id FROM causes ORDER BY id COLLATE "C"),
    'acceptedAt', board_event_time(b.accepted_at), 'acceptedBy', b.accepted_by,
    'cancelReason', b.cancel_reason, 'version', b.version,
    'createdAt', board_event_time(b.created_at), 'updatedAt', board_event_time(b.updated_at)))
    -- Omit absent optionals but preserve every JSON null inside user data.
    || coalesce((SELECT jsonb_object_agg(k,v) FROM (VALUES
        ('metadata',b.metadata), ('input',b.input), ('resultSchema',b.result_schema),
        ('result',b.result), ('failure',b.failure), ('completion',b.completion)
      ) fields(k,v) WHERE v IS NOT NULL), '{}'::jsonb)
$$;

-- SQL counterpart of swarms::append_event for engine-authored item updates.
-- Call only for rows returned by a completion IS NULL guarded UPDATE.
CREATE FUNCTION publish_board_member_item(b board_items) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  n bigint;
  project_name text;
  body jsonb := jsonb_build_object('action','updated','item',board_member_item_view(b));
  inst text;
  pos bigint;
BEGIN
  UPDATE swarms SET seq=seq+1, updated_at=now()
    WHERE id=b.swarm_id AND org_id=b.org_id RETURNING seq,project INTO STRICT n,project_name;
  INSERT INTO swarm_events(swarm_id,seq,org_id,kind,actor,author_kind,author_principal,payload)
    VALUES (b.swarm_id,n,b.org_id,'swarm.item','engine','engine','engine',body);
  PERFORM daimyo_mark_wake('w:swarm:' || b.swarm_id);

  UPDATE machine_instances SET next_seq=next_seq+1, needs_pump=true, updated_at=now()
    WHERE host_kind='swarm' AND host_id=b.swarm_id AND org_id=b.org_id
      AND status IN ('active','faulted') RETURNING id,next_seq-1 INTO inst,pos;
  IF FOUND THEN
    INSERT INTO machine_inbox(id,instance_id,org_id,seq,kind,name,payload,author_kind,trust,sender,hop,dedupe_key)
      VALUES(board_event_id(),inst,b.org_id,pos,'board',b.status,body,'engine','private','engine',0,'swarm-event:'||n);
  END IF;

  -- Org/project slugs and swarm ULIDs are already safe NATS tokens.
  INSERT INTO outbox(org_id,subject,event) VALUES (b.org_id,
    'daimyo.'||b.org_id||'.swarms.'||project_name||'.'||b.swarm_id,
    jsonb_build_object('id',board_event_id(),'source','/orgs/'||b.org_id||'/projects/'||project_name,
      'type','daimyo.swarm.v1','subject','swarms/'||b.swarm_id,'time',board_event_time(clock_timestamp()),
      'sequence',n,'datacontenttype','application/json','data',jsonb_build_object(
        'swarm',b.swarm_id,'seq',n,'kind','swarm.item','actor','engine',
        'authorKind','engine','authorPrincipal','engine','payload',body)));
END $$;

-- Run -> swarm -> board item -> machine. Never acquire the host for the
-- first time from a row trigger on an already locked board item.
CREATE OR REPLACE FUNCTION board_member_run_settle() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  settled board_items;
  prior_actor text := current_setting('app.board_actor', true);
BEGIN
 IF NEW.state IN ('succeeded','failed','canceled','timed_out') AND OLD.state IS DISTINCT FROM NEW.state THEN
   PERFORM FROM swarms WHERE id IN (SELECT swarm_id FROM board_items
     WHERE member_run_id=NEW.id AND completion IS NULL) ORDER BY id FOR NO KEY UPDATE;
   PERFORM set_config('app.board_actor', 'workflow:' || NEW.id, true);
   FOR settled IN
   UPDATE board_items SET
       status = CASE NEW.state WHEN 'succeeded' THEN 'done'
                               WHEN 'canceled' THEN 'canceled' ELSE 'failed' END,
       result = CASE WHEN NEW.state = 'succeeded' THEN NEW.output ELSE result END,
       failure = CASE WHEN NEW.state IN ('failed','timed_out')
                      THEN jsonb_build_object('reason', 'run_' || NEW.state, 'runId', NEW.id,
                                              'detail', NEW.failure) END,
       cancel_reason = CASE WHEN NEW.state = 'canceled' THEN coalesce(cancel_reason, 'run canceled') END,
       version = version + 1, updated_at = now()
     WHERE member_run_id = NEW.id AND completion IS NULL RETURNING *
   LOOP
     PERFORM publish_board_member_item(settled);
   END LOOP;
   PERFORM set_config('app.board_actor', coalesce(prior_actor,''), true);
 END IF;
 RETURN NEW;
END $$;
