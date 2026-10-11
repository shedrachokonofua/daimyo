-- Current-generation validation failures must block all workflow starts.
ALTER TABLE workflows ADD COLUMN not_ready_reason text;
