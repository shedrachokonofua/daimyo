-- Extend event_waits for non-NATS / wildcard sources and clean cancellation.
-- Single-table additive migration to avoid cross-table lock deadlocks.
ALTER TABLE event_waits
    ADD COLUMN source jsonb,
    ADD COLUMN subscription_id text,
    ADD COLUMN matched_event_id text;

CREATE INDEX event_waits_open_source_idx
    ON event_waits(org_id) WHERE source IS NOT NULL AND matched_at IS NULL;
