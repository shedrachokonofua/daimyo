-- The memory stores a schedule's tasks hold (SPEC-0004): a task no request
-- creates has nobody to attach stores for it, so the schedule that fires it
-- names them. A JSON list of `{store, access, instructions}`, empty for a
-- schedule that names none and for every workflow schedule.
ALTER TABLE schedules ADD COLUMN memory jsonb NOT NULL DEFAULT '[]'::jsonb;
