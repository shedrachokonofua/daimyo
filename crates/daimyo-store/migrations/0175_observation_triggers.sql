-- Replace `machine_effects.retry_policy` (generated STORED -> trigger-maintained
-- column) so adding readOnly MCP 'safe' classification never rewrites the whole
-- `machine_effects` table under ACCESS EXCLUSIVE lock, and split out all other
-- table changes into separate single-table migrations (0176-0181) so no
-- migration can AB/BA deadlock across hot tables against live traffic.
DROP TRIGGER IF EXISTS fence_unrepeatable_call ON machine_effects;
DROP TRIGGER IF EXISTS schedule_probe ON machine_effects;
DROP TRIGGER IF EXISTS record_execution ON machine_effects;
DROP TRIGGER IF EXISTS a_set_retry_policy ON machine_effects;

ALTER TABLE machine_effects
    DROP COLUMN retry_policy;

-- Adding a nullable/constant-default column is metadata-only O(1) in PostgreSQL.
ALTER TABLE machine_effects
    ADD COLUMN retry_policy text NOT NULL DEFAULT 'reconcile';

CREATE OR REPLACE FUNCTION machine_set_retry_policy() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.retry_policy := CASE
        WHEN NEW.effect->>'effect' IS DISTINCT FROM 'call' THEN 'idempotent'
        WHEN NOT (NEW.effect->'request' ? 'tool')
         AND upper(coalesce(NEW.effect#>>'{request,method}','GET')) IN ('GET','HEAD','OPTIONS') THEN 'safe'
        WHEN (NEW.effect->'request' ? 'tool')
         AND NEW.effect->'readOnly' = 'true'::jsonb THEN 'safe'
        WHEN NEW.effect->'idempotent' = 'true'::jsonb THEN 'idempotent'
        ELSE 'reconcile'
    END;
    RETURN NEW;
END $$;

CREATE TRIGGER a_set_retry_policy
    BEFORE INSERT OR UPDATE OF effect ON machine_effects
    FOR EACH ROW EXECUTE FUNCTION machine_set_retry_policy();

-- Backfill only live pending rows and active polling probes (tiny set, fast).
-- Historical completed rows already recorded their policy in `execution_history`.
UPDATE machine_effects
SET retry_policy = CASE
    WHEN effect->>'effect' IS DISTINCT FROM 'call' THEN 'idempotent'
    WHEN NOT (effect->'request' ? 'tool')
     AND upper(coalesce(effect#>>'{request,method}','GET')) IN ('GET','HEAD','OPTIONS') THEN 'safe'
    WHEN (effect->'request' ? 'tool')
     AND effect->'readOnly' = 'true'::jsonb THEN 'safe'
    WHEN effect->'idempotent' = 'true'::jsonb THEN 'idempotent'
    ELSE 'reconcile'
END
WHERE status = 'pending' OR probe_at IS NOT NULL;

CREATE TRIGGER record_execution AFTER INSERT OR UPDATE OF status,claimed_until,uncertain,attempts
    ON machine_effects FOR EACH ROW EXECUTE FUNCTION record_execution();

CREATE TRIGGER fence_unrepeatable_call
    BEFORE UPDATE OF claimed_until,attempts,status,uncertain,not_before ON machine_effects
    FOR EACH ROW WHEN (OLD.status = 'pending' AND OLD.retry_policy = 'reconcile')
    EXECUTE FUNCTION fence_unrepeatable_call();

CREATE OR REPLACE FUNCTION machine_schedule_probe() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    policy jsonb := NEW.effect->'every';
    delay_s double precision;
BEGIN
    IF policy->'fixed' = 'true'::jsonb THEN
        delay_s := (policy->>'after')::float8;
        NEW.probe_at := now()+make_interval(secs=>delay_s);
    ELSE
        delay_s := least((policy->>'cap')::float8, (policy->>'after')::float8 *
            power(2,least(20,coalesce((policy->>'round')::int,0))));
        NEW.probe_at := now()+make_interval(secs=>delay_s*(0.8+random()*0.2));
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER schedule_probe BEFORE UPDATE OF status ON machine_effects
    FOR EACH ROW WHEN (OLD.status='pending' AND NEW.status<>'pending' AND NEW.effect ? 'every'
        AND OLD.retry_policy='safe' AND NOT NEW.dispatch_canceled)
    EXECUTE FUNCTION machine_schedule_probe();
