-- pg_lattice refuses a document column that may be NULL (found running
-- against aether-postgres 19.0): a tombstone keeps JSON `null` instead of
-- SQL NULL, so `deleted_at` alone marks a deleted record.
UPDATE state_records SET data = 'null'::jsonb WHERE data IS NULL;
ALTER TABLE state_records
    ALTER COLUMN data SET DEFAULT 'null'::jsonb,
    ALTER COLUMN data SET NOT NULL;

-- Projection views also carry deleted_at/expires_at, so a reader can drop
-- tombstones and expired records (pg_lattice scopes match equality only).
CREATE OR REPLACE FUNCTION daimyo_attach_projection(p_view text, p_org text, p_store text,
                                                    p_collection text, p_fields jsonb)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
DECLARE
  v_id uuid;
BEGIN
  IF p_view !~ '^[a-z0-9_]{1,63}$' THEN
    RAISE EXCEPTION 'invalid projection view name %', p_view USING ERRCODE = '22023';
  END IF;
  -- observe mode: only the declared aliases are published, never discovered keys.
  v_id := lattice.attach('public.state_records', view => 'daimyo_views.' || p_view,
                         json_column => 'data',
                         scope => jsonb_build_object('org_id', p_org, 'store', p_store,
                                                    'collection', p_collection),
                         include => ARRAY['id', 'version', 'deleted_at', 'expires_at'],
                         fields => p_fields, mode => 'observe', auto_publish => false);
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'daimyo_agent') THEN
    EXECUTE format('GRANT SELECT ON daimyo_views.%I TO daimyo_agent', p_view);
  END IF;
  RETURN v_id;
END $$;
