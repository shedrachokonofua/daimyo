-- What the engine role needs from the PG-19 extensions (found running as
-- daimyo_engine against aether-postgres 19.0). Each block runs only when
-- its extension is installed.
--
-- pg_lattice and pg_loro attach to a table only for its owner (membership
-- counts), judged by the session's own role: a SECURITY DEFINER wrapper
-- does not lend its owner. So a NOLOGIN role owns exactly the tables they
-- bind (state_records, doc_crdt) and the engine is its member. A migrator
-- that cannot create roles leaves a warning: projections and CRDT
-- bindings then stay unattached and the store answers as on plain
-- PostgreSQL.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_extension WHERE extname IN ('pg_lattice', 'pg_loro')) THEN
    RETURN;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'daimyo_bindings') THEN
    BEGIN
      CREATE ROLE daimyo_bindings NOLOGIN;
    EXCEPTION WHEN insufficient_privilege THEN
      RAISE WARNING 'cannot create role daimyo_bindings: extension bindings stay unattached';
      RETURN;
    END;
  END IF;
  GRANT CREATE ON SCHEMA public TO daimyo_bindings;
  ALTER TABLE state_records OWNER TO daimyo_bindings;
  ALTER TABLE doc_crdt OWNER TO daimyo_bindings;
  GRANT daimyo_bindings TO daimyo_engine;
END $$;

-- pg_lattice: projection views are created in daimyo_views, checked
-- against the session's role.
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_lattice') THEN
    GRANT CREATE ON SCHEMA daimyo_views TO daimyo_engine;
  END IF;
END $$;

-- pg_loro: value functions need USAGE on schema loro.
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_loro') THEN
    GRANT USAGE ON SCHEMA loro TO daimyo_engine;
  END IF;
END $$;
