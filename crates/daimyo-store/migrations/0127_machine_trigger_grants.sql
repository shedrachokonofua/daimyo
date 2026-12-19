-- Grant runtime role privileges on `machine_trigger_subscriptions`
-- (created in 0124_machine_triggers.sql without role GRANTs).
GRANT SELECT, INSERT, UPDATE, DELETE ON machine_trigger_subscriptions TO daimyo_api, daimyo_engine;
