-- pg_cedar principals (#21): each caller is registered once in pg_cedar
-- under its opaque subject; daimyo remembers the principal id and the
-- subject_epoch its assertions must carry (cedar_internal lives in this
-- same database, so the two move together).
CREATE TABLE cedar_principals (
    org_id        text NOT NULL,
    recipient     text NOT NULL,
    actor_kind    text NOT NULL,
    principal_id  uuid NOT NULL,
    subject_epoch bigint NOT NULL,
    PRIMARY KEY (org_id, recipient)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON cedar_principals TO daimyo_engine;

-- The broker calls pg_cedar's admin functions it needs; pg_cedar revokes
-- them from PUBLIC. Without the extension this is a no-op.
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_cedar') THEN
    GRANT EXECUTE ON FUNCTION cedar.register_principal(text, text, text, text, text[], text, text),
                              cedar.issue(uuid, uuid, jsonb, timestamptz, uuid, bigint),
                              cedar.revoke(uuid, bigint),
                              cedar.stage(bytea, bytea),
                              cedar.activate(text, bigint, text, text)
      TO daimyo_engine;
  END IF;
END $$;
