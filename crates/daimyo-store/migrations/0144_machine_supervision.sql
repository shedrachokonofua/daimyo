-- Existing definitions have no version and never acquire a new execution status.
ALTER TABLE machine_instances
    DROP CONSTRAINT machine_instances_status_check,
    ADD CHECK (status IN ('active','completed','failed','closed','faulted','draining')),
    ADD COLUMN fault jsonb,
    ADD COLUMN recovery_hold boolean NOT NULL DEFAULT false,
    ADD COLUMN waiting_since timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN lifetime_at timestamptz,
    ADD COLUMN lifetime_reported boolean NOT NULL DEFAULT false;
CREATE INDEX machine_lifetime_due ON machine_instances(lifetime_at)
    WHERE NOT lifetime_reported AND status IN ('active','faulted');

CREATE TABLE machine_alerts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id text NOT NULL,
    instance_id text NOT NULL REFERENCES machine_instances ON DELETE CASCADE,
    reason text NOT NULL,
    detail jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published boolean NOT NULL DEFAULT false
);
CREATE INDEX machine_alert_pending ON machine_alerts(id) WHERE NOT published;
CREATE INDEX machine_alert_recent ON machine_alerts(instance_id,id DESC);
ALTER TABLE machine_alerts ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_alert_org ON machine_alerts USING (org_id=current_setting('app.org_id',true));
GRANT SELECT, INSERT, UPDATE ON machine_alerts TO daimyo_api, daimyo_engine;

-- Includes old writers during a rolling update. Never put event contents or
-- CEL errors (which may contain input data) on the public notification bus.
CREATE FUNCTION machine_notice() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='machine_inbox' THEN
        INSERT INTO machine_alerts(org_id,instance_id,reason,detail)
        VALUES(NEW.org_id,NEW.instance_id,'deadLetter',jsonb_build_object('eventId',NEW.id,'kind',NEW.kind));
    ELSE
        INSERT INTO machine_alerts(org_id,instance_id,reason,detail)
        VALUES(NEW.org_id,NEW.id,'faulted',NEW.fault);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER machine_dead_letter AFTER UPDATE OF status ON machine_inbox
    FOR EACH ROW WHEN (NEW.status='dead_letter' AND OLD.status<>NEW.status) EXECUTE FUNCTION machine_notice();
CREATE TRIGGER machine_fault AFTER UPDATE OF status ON machine_instances
    FOR EACH ROW WHEN (NEW.status='faulted' AND OLD.status<>NEW.status) EXECUTE FUNCTION machine_notice();

-- Independent of machine lifetime. A deletion of provenance must never permit
-- an operation to be repeated. Only an authoritative receipt frees a resource.
CREATE TABLE machine_operations (
    org_id text NOT NULL,
    operation_key text NOT NULL,
    resource text NOT NULL,
    identity_spec jsonb NOT NULL,
    request_hash text NOT NULL,
    instance_id text NOT NULL,
    effect_id bigint NOT NULL UNIQUE,
    status text NOT NULL CHECK(status IN ('pending','applied','refused','unknown')),
    result jsonb,
    ambiguous boolean NOT NULL DEFAULT false,
    deadline timestamptz NOT NULL DEFAULT now()+interval '10 minutes',
    escalated boolean NOT NULL DEFAULT false,
    probe_scheduled boolean NOT NULL DEFAULT false,
    PRIMARY KEY(org_id,operation_key)
);
CREATE UNIQUE INDEX one_resource_writer ON machine_operations(org_id,resource)
    WHERE status IN ('pending','unknown');
CREATE INDEX machine_waiting_writers ON machine_effects(org_id,(effect#>>'{mutation,resource}'),id)
    WHERE status='pending' AND effect ? 'mutation';
CREATE INDEX machine_ops_by_instance ON machine_operations(instance_id);
ALTER TABLE machine_operations ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_operation_org ON machine_operations USING (org_id=current_setting('app.org_id',true));
GRANT SELECT, INSERT, UPDATE ON machine_operations TO daimyo_api, daimyo_engine;

CREATE FUNCTION machine_operation_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status='pending' AND NOT NEW.uncertain THEN
        -- Reclaim after losing the previous worker with no recorded outcome.
        UPDATE machine_operations SET ambiguous=true WHERE effect_id=NEW.id AND status='pending';
        RETURN NEW;
    END IF;
    UPDATE machine_operations SET status=CASE WHEN NEW.uncertain THEN 'unknown'
        WHEN NEW.status='applied' THEN 'applied' ELSE 'refused' END,
        result=NEW.result->'receipt'
        WHERE effect_id=NEW.id AND org_id=NEW.org_id AND status IN ('pending','unknown');
    IF FOUND AND NEW.uncertain THEN
        INSERT INTO machine_alerts(org_id,instance_id,reason,detail)
        VALUES(NEW.org_id,NEW.instance_id,'unknown',jsonb_build_object('effectId',NEW.id));
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER operation_receipt AFTER UPDATE ON machine_effects
    FOR EACH ROW WHEN (NEW.effect ? 'mutation' AND (NEW.uncertain OR NEW.status<>'pending' OR
        (OLD.claimed_until IS NOT NULL AND NEW.attempts>OLD.attempts)))
    EXECUTE FUNCTION machine_operation_receipt();

-- A repeat is created only after the preceding read settles. Use the original
-- journal sequence and allocate a new outbox ordinal under the machine lock.
ALTER TABLE machine_effects ADD COLUMN probe_at timestamptz;
CREATE INDEX machine_probe_due ON machine_effects(probe_at) WHERE probe_at IS NOT NULL;
CREATE FUNCTION machine_schedule_probe() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    policy jsonb := NEW.effect->'every';
    delay_s double precision;
BEGIN
    delay_s := least((policy->>'cap')::float8, (policy->>'after')::float8 *
        power(2,least(20,coalesce((policy->>'round')::int,0))));
    NEW.probe_at := now()+make_interval(secs=>delay_s*(0.8+random()*0.2));
    RETURN NEW;
END $$;
CREATE TRIGGER schedule_probe BEFORE UPDATE OF status ON machine_effects
    FOR EACH ROW WHEN (OLD.status='pending' AND NEW.status<>'pending' AND NEW.effect ? 'every'
        AND OLD.retry_policy='safe' AND NOT NEW.dispatch_canceled)
    EXECUTE FUNCTION machine_schedule_probe();

-- Preserve group receipts while the controller is held. Same INV-BOARD-11 rule as 0125.
CREATE OR REPLACE FUNCTION board_group_settle() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  inst text;
  total int; done int; failed int; canceled int;
  outcome text;
  dedupe text := 'board-group:' || NEW.item_group;
  next bigint;
BEGIN
  SELECT id INTO inst FROM machine_instances
   WHERE host_kind = 'swarm' AND host_id = NEW.swarm_id AND status IN ('active','faulted')
   FOR UPDATE;
  IF inst IS NULL OR EXISTS (SELECT FROM machine_inbox WHERE instance_id = inst AND dedupe_key = dedupe) THEN
    RETURN NULL;
  END IF;
  SELECT count(*),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'done'),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'failed'),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'canceled')
    INTO total, done, failed, canceled
    FROM board_items WHERE swarm_id = NEW.swarm_id AND item_group = NEW.item_group;
  outcome := CASE WHEN failed > 0 THEN 'failed'
                  WHEN canceled > 0 THEN 'canceled'
                  WHEN total > 0 AND done = total THEN 'done' END;
  IF outcome IS NULL THEN
    RETURN NULL;
  END IF;
  UPDATE machine_instances SET next_seq = next_seq + 1, needs_pump = true, updated_at = now()
   WHERE id = inst RETURNING next_seq - 1 INTO next;
  INSERT INTO machine_inbox (id, instance_id, org_id, seq, kind, name, payload, author_kind, trust,
                             sender, hop, dedupe_key)
  VALUES ('bg' || replace(gen_random_uuid()::text, '-', ''), inst, NEW.org_id, next, 'board',
          'group_settled',
          jsonb_build_object('group', NEW.item_group, 'outcome', outcome, 'total', total,
            'done', done, 'failed', failed, 'canceled', canceled,
            'pending', total - done - failed - canceled,
            'items', (SELECT coalesce(jsonb_agg(jsonb_build_object('id', id, 'key', item_key,
                                'status', status) ORDER BY created_at, id), '[]'::jsonb)
                        FROM (SELECT id, item_key, status, created_at FROM board_items
                               WHERE swarm_id = NEW.swarm_id AND item_group = NEW.item_group
                               ORDER BY created_at, id LIMIT 200) g)),
          'engine', 'private', 'board', 0, dedupe);
  RETURN NULL;
END $$;
