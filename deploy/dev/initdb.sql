-- Roles used by Daimyo. The database itself is owned by `daimyo` (POSTGRES_USER),
-- which also runs the migrations in crates/daimyo-store/migrations.
--
--   daimyo         schema owner, runs migrations
--   daimyo_api     RLS-enforced role used by API request handlers
--   daimyo_engine  BYPASSRLS role used by cross-org loops; every query filters org_id
--   daimyo_bindings  NOLOGIN owner of state_records and doc_crdt, so the engine
--                  (a member) can attach pg_lattice / pg_loro (PG-19 aether image)

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'daimyo_api') THEN
    CREATE ROLE daimyo_api LOGIN PASSWORD 'daimyo';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'daimyo_engine') THEN
    CREATE ROLE daimyo_engine LOGIN PASSWORD 'daimyo' BYPASSRLS;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'daimyo_bindings') THEN
    CREATE ROLE daimyo_bindings NOLOGIN;
  END IF;
END
$$;

-- The engine role deliberately bypasses row-level security: its loops span orgs and
-- filter org_id explicitly in every query (plan decision P6).
ALTER ROLE daimyo_engine BYPASSRLS;
