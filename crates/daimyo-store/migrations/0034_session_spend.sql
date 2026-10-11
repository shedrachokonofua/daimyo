-- Session model spend (L-D7, §8.4).
--
-- A session's model keys belong to the session, so a turn's spend is the
-- growth of the session's cumulative spend between two readings. `spend_read_usd`
-- is the last reading (the sum over the session's unrevoked model keys, as
-- LiteLLM reported it) and `spend_read_turn` the turn whose end took it, the
-- turn the next reading's growth or the close's last delta lands on.
BEGIN;
ALTER TABLE sessions ADD COLUMN spend_read_usd numeric(12, 6) NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN spend_read_turn text;
COMMIT;
