-- The revision compiled from an agent's current spec (§6.2). Content-hash
-- dedup can map a spec back to an earlier revision (a revert), so the highest
-- revision number is not the spec's revision; `revision: latest` endpoints
-- resolve to this column instead. NULL until the controller reconciles the
-- spec, which it does for every agent when it starts.
ALTER TABLE agents ADD COLUMN current_revision text;
