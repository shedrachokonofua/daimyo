-- Events a trigger consumer keeps failing on. Each is still being redelivered;
-- the row says so, with the reason, and outlives the event in the stream.
--
-- Back to an image from before this migration: it runs fine beside the table,
-- but its migrate Job does not know "additive" names yet and refuses. Deploy it
-- with migrate.enabled=false and leave the table. To let its Job run again, with
-- every newer server stopped, as the owner (this deletes the rows):
--   BEGIN;
--   DROP TABLE trigger_failures;
--   DELETE FROM _sqlx_migrations WHERE version = 150;
--   COMMIT;
BEGIN;

CREATE TABLE trigger_failures (
    org             text NOT NULL,
    stream          text NOT NULL,
    stream_sequence bigint NOT NULL,
    subject         text NOT NULL,
    event           jsonb NOT NULL,
    reason          text NOT NULL,
    deliveries      bigint NOT NULL,
    first_failed_at timestamptz NOT NULL DEFAULT now(),
    last_failed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org, stream, stream_sequence)
);

ALTER TABLE trigger_failures ENABLE ROW LEVEL SECURITY;
CREATE POLICY trigger_failures_org_isolation ON trigger_failures
    USING (org = current_setting('app.org_id', true))
    WITH CHECK (org = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON trigger_failures TO daimyo_api, daimyo_engine;

COMMIT;
