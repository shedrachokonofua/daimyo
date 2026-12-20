-- The outbox is mutable work. Its history records transitions, never request
-- headers, bodies, credentials or tool results. Journal coordinates survive
-- retries and are never reset by restoration.
ALTER TABLE machine_instances ADD COLUMN epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE machine_effects
    ADD COLUMN uncertain boolean NOT NULL DEFAULT false,
    ADD COLUMN retry_policy text GENERATED ALWAYS AS (
        CASE WHEN effect->>'effect' IS DISTINCT FROM 'call' THEN 'idempotent'
             WHEN NOT (effect->'request' ? 'tool')
              AND upper(coalesce(effect#>>'{request,method}','GET')) IN ('GET','HEAD','OPTIONS') THEN 'safe'
             WHEN effect->'idempotent' = 'true'::jsonb THEN 'idempotent'
             ELSE 'reconcile' END
    ) STORED;

CREATE TABLE execution_history (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id text NOT NULL,
    instance_id text NOT NULL,
    epoch bigint NOT NULL,
    journal_seq bigint NOT NULL,
    ordinal integer NOT NULL,
    attempt integer NOT NULL,
    operation text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('private','shared','external')),
    retry text NOT NULL CHECK (retry IN ('safe','idempotent','reconcile','unsafe')),
    reversal text NOT NULL CHECK (reversal IN ('none','restore','compensate','irreversible')),
    phase text NOT NULL CHECK (phase IN ('scheduled','running','completed','failed','uncertain','compensated')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX execution_history_host ON execution_history(instance_id,seq);
ALTER TABLE execution_history ENABLE ROW LEVEL SECURITY;
CREATE POLICY execution_history_org ON execution_history USING (org_id = current_setting('app.org_id',true));
GRANT SELECT, INSERT ON execution_history TO daimyo_engine;

CREATE FUNCTION record_execution() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    op text := coalesce(NEW.effect->>'effect','unknown');
    phase text;
BEGIN
    IF TG_OP = 'INSERT' THEN phase := 'scheduled';
    ELSIF NEW.uncertain THEN phase := 'uncertain';
    ELSIF NEW.status = 'applied' THEN phase := 'completed';
    ELSIF NEW.status = 'failed' THEN phase := 'failed';
    ELSIF NEW.claimed_until IS NOT NULL THEN phase := 'running';
    ELSE phase := 'failed';
    END IF;
    INSERT INTO execution_history(org_id,instance_id,epoch,journal_seq,ordinal,
        attempt,operation,scope,retry,reversal,phase)
    SELECT NEW.org_id, NEW.instance_id, m.epoch, NEW.journal_seq, NEW.ordinal,
        NEW.attempts, op,
        CASE WHEN op='call' THEN 'external' ELSE 'shared' END,
        NEW.retry_policy,
        CASE WHEN op='call' AND NEW.retry_policy <> 'safe' THEN 'irreversible' ELSE 'none' END,
        phase
    FROM machine_instances m WHERE m.id=NEW.instance_id;
    RETURN NEW;
END $$;
CREATE TRIGGER record_execution AFTER INSERT OR UPDATE OF status,claimed_until,uncertain,attempts
    ON machine_effects FOR EACH ROW EXECUTE FUNCTION record_execution();
-- Pre-0134 workers only understand not_before. Fence their claim query
-- from the first dispatch through resolution, including across rollback
-- of the server image. Lease expiry still drives the new expiry sweep.
CREATE FUNCTION fence_unrepeatable_call() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.uncertain THEN
        IF NEW.uncertain OR NEW.status = 'pending' THEN RETURN NULL; END IF;
    ELSIF NEW.status <> 'pending' THEN
        IF OLD.claimed_until <= clock_timestamp() THEN RETURN NULL; END IF;
    ELSIF NEW.attempts > 0 THEN
        IF OLD.attempts > 0 AND NEW.attempts > OLD.attempts THEN RETURN NULL; END IF;
        NEW.not_before := 'infinity';
        NEW.uncertain := NEW.claimed_until IS NULL;
    END IF;
    IF NEW.status <> 'pending' THEN NEW.not_before := NULL; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER fence_unrepeatable_call
    BEFORE UPDATE OF claimed_until,attempts,status,uncertain,not_before ON machine_effects
    FOR EACH ROW WHEN (OLD.status = 'pending' AND OLD.retry_policy = 'reconcile')
    EXECUTE FUNCTION fence_unrepeatable_call();

-- Keep an active lease valid. A released retry has no proven outcome.
UPDATE machine_effects SET uncertain = claimed_until IS NULL
WHERE status = 'pending' AND attempts > 0 AND retry_policy = 'reconcile';


CREATE TABLE execution_checkpoints (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id text NOT NULL,
    instance_id text NOT NULL REFERENCES machine_instances(id) ON DELETE CASCADE,
    epoch bigint NOT NULL,
    journal_seq bigint NOT NULL,
    inbox_watermark bigint NOT NULL,
    effect_watermark bigint NOT NULL,
    revision text,
    def_hash text NOT NULL,
    definition jsonb NOT NULL,
    snapshot jsonb NOT NULL,
    resources jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX execution_checkpoints_host ON execution_checkpoints(instance_id,id);
ALTER TABLE execution_checkpoints ENABLE ROW LEVEL SECURITY;
CREATE POLICY execution_checkpoints_org ON execution_checkpoints USING (org_id = current_setting('app.org_id',true));
GRANT SELECT, INSERT ON execution_checkpoints TO daimyo_engine;
